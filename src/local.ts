import { integer } from "./bytes.js";
import { PendingWatch, type Driver, type Attempt, type AttemptOptions } from "./driver.js";
import { ErrorCode, FDBError } from "./errors.js";
import { Storage, type OpenOptions } from "./storage.js";
import { type Registration, LocalAttempt } from "./local-attempt.js";

export class LocalDriver implements Driver {
  readonly store: Storage;
  readonly #interval: number;
  readonly #watches = new Set<Registration>();
  #timer: NodeJS.Timeout | undefined;

  constructor(options: OpenOptions) {
    this.#interval = integer("watchPollMs", options.watchPollMs ?? 25, 1);
    this.store = new Storage(options);
  }
  begin(options: AttemptOptions): Attempt {
    return new LocalAttempt(this, options);
  }
  register(key: Buffer, since: bigint): Registration {
    const watch = new PendingWatch(() => {
      this.#watches.delete(registration);
      if (!this.#watches.size) {
        clearInterval(this.#timer);
        this.#timer = undefined;
      }
    });
    const registration = { key, since, watch };
    return registration;
  }
  activate(watches: Registration[]): void {
    for (const registration of watches) {
      if (!registration.watch.finished) {
        this.#watches.add(registration);
      }
    }
    if (!this.#watches.size) {
      return;
    }
    this.#timer ??= setInterval(() => this.#poll(), this.#interval);
    this.#poll();
  }
  #poll(): void {
    try {
      this.store.changes((head, floor, changed) => {
        for (const entry of this.#watches) {
          if (entry.since < floor) {
            entry.watch.finish(
              new FDBError(ErrorCode.pastVersion, "Watch history expired"),
            );
          } else if (entry.since < head && changed(entry.key, entry.since)) {
            entry.watch.finish();
          } else {
            entry.since = head;
          }
        }
      });
    } catch (error) {
      if (error instanceof FDBError && error.retryable) {
        return;
      }
      for (const { watch } of this.#watches) {
        watch.finish(error);
      }
    }
  }
  close(): void {
    for (const { watch } of this.#watches) {
      watch.cancel();
    }
    this.store.close();
  }
}
