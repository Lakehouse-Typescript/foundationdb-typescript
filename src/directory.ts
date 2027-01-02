import { bytes, keyBytes, type Bytes } from "./bytes.js";
import { Database, type Transaction } from "./database.js";
import { DirectoryError, Scope, startsWith } from "./directory-scope.js";
import { Subspace } from "./tuple.js";

export { DirectoryError };

export type DirectoryPath = string | readonly string[];
export interface DirectoryOptions {
  layer?: Bytes;
}
export interface CreateDirectoryOptions extends DirectoryOptions {
  prefix?: Bytes;
}
export interface DirectoryLayerOptions {
  nodePrefix?: Bytes;
  contentPrefix?: Bytes;
  allowManualPrefixes?: boolean;
}

type Context = Database | Transaction;
const PARTITION = Buffer.from("partition");
const LAYER = Buffer.from("layer");
function pathOf(path: DirectoryPath, root = false): string[] {
  if (typeof path !== "string" && !Array.isArray(path)) {
    throw new TypeError("Expected a directory name or an array of names");
  }
  const names = typeof path === "string" ? [path] : [...path];
  if (names.some((x) => typeof x !== "string")) {
    throw new TypeError("Expected a directory name or an array of names");
  }
  if (!root && !names.length) {
    throw new DirectoryError("Operation requires a path below the root");
  }
  return names;
}

interface Node {
  scope: Scope;
  node: Subspace;
  prefix: Buffer;
  layer: Buffer;
  link: Buffer;
}
function partition(prefix: Buffer): Scope {
  return new Scope(Buffer.concat([prefix, Buffer.of(0xfe)]), prefix, false);
}

const tails = new WeakMap<Transaction, Promise<void>>();
function run<T>(
  context: Context,
  body: (tx: Transaction) => Promise<T>,
): Promise<T> {
  if (context instanceof Database) {
    return context.transact(body);
  }
  // Multiple concurrent creations on a single transaction share one write set.
  // Serialize metadata lookups so siblings see parents allocated by earlier calls.
  const next = (tails.get(context) ?? Promise.resolve()).then(() =>
    body(context),
  );
  tails.set(
    context,
    next.then(
      () => {},
      () => {},
    ),
  );
  return next;
}

export class Directory extends Subspace {
  readonly #layer: Buffer;
  readonly path: readonly string[];
  readonly #owner: DirectoryLayer;
  /** @internal */
  static fromNode(
    owner: DirectoryLayer,
    path: string[],
    node: Node,
  ): Directory {
    return new Directory(owner, path, node);
  }
  private constructor(owner: DirectoryLayer, path: string[], node: Node) {
    super([], node.prefix);
    this.#owner = owner;
    this.path = Object.freeze([...path]);
    this.#layer = Buffer.from(node.layer);
  }
  get layer(): Buffer {
    return Buffer.from(this.#layer);
  }
  get isPartition(): boolean {
    return this.#layer.equals(PARTITION);
  }
  override get prefix(): Buffer {
    if (this.isPartition) {
      throw new DirectoryError(
        "Use a child directory for keys inside a partition",
      );
    }
    return super.prefix;
  }
  #relative(path: DirectoryPath, self = false): string[] {
    return [...this.path, ...pathOf(path, self)];
  }
  create(
    context: Context,
    path: DirectoryPath,
    options?: CreateDirectoryOptions,
  ): Promise<Directory> {
    return this.#owner.create(context, this.#relative(path), options);
  }
  createOrOpen(
    context: Context,
    path: DirectoryPath,
    options?: DirectoryOptions,
  ): Promise<Directory> {
    return this.#owner.createOrOpen(context, this.#relative(path), options);
  }
  open(
    context: Context,
    path: DirectoryPath,
    options?: DirectoryOptions,
  ): Promise<Directory> {
    return this.#owner.open(context, this.#relative(path), options);
  }
  list(context: Context, path: DirectoryPath = []): Promise<string[]> {
    return this.#owner.list(context, this.#relative(path, true));
  }
  exists(context: Context, path: DirectoryPath = []): Promise<boolean> {
    return this.#owner.exists(context, this.#relative(path, true));
  }
  move(
    context: Context,
    source: DirectoryPath,
    destination: DirectoryPath,
  ): Promise<Directory> {
    return this.#owner.move(
      context,
      this.#relative(source),
      this.#relative(destination),
    );
  }
  moveTo(context: Context, path: DirectoryPath): Promise<Directory> {
    return this.#owner.move(context, this.path, path);
  }
  remove(context: Context, path: DirectoryPath = []): Promise<void> {
    return this.#owner.remove(context, this.#relative(path, true));
  }
  removeIfExists(context: Context, path: DirectoryPath = []): Promise<boolean> {
    return this.#owner.removeIfExists(context, this.#relative(path, true));
  }
}

export class DirectoryLayer {
  readonly #scope: Scope;
  constructor(options: DirectoryLayerOptions = {}) {
    this.#scope = new Scope(
      keyBytes(options.nodePrefix ?? Buffer.of(0xfe)),
      keyBytes(options.contentPrefix ?? ""),
      options.allowManualPrefixes ?? false,
    );
  }

  async #walk(
    tx: Transaction,
    path: string[],
    create?: CreateDirectoryOptions,
  ): Promise<Node | undefined> {
    let scope = this.#scope;
    await scope.check(tx);
    let parent = scope.root;
    let found: Node | undefined;
    for (let i = 0; i < path.length; i++) {
      const last = i === path.length - 1;
      const link = parent.pack([0, path[i]!]);
      let prefix = await tx.get(link);
      let layer: Buffer;
      if (prefix) {
        if (
          !prefix.length ||
          startsWith(prefix, scope.nodes.prefix) ||
          startsWith(scope.nodes.prefix, prefix)
        ) {
          throw new DirectoryError("Invalid directory prefix");
        }
        const value = await tx.get(scope.nodes.pack([prefix, LAYER]));
        if (!value) {
          throw new DirectoryError("Directory layer metadata is missing");
        }
        layer = value;
      } else {
        if (!create) {
          return undefined;
        }
        await scope.check(tx, true);
        if (last && create.prefix !== undefined) {
          if (!scope.manual) {
            throw new DirectoryError(
              "Enable manual prefixes to choose a prefix",
            );
          }
          prefix = keyBytes(create.prefix);
          if (!(await scope.available(tx, prefix))) {
            throw new DirectoryError("Directory prefix already in use");
          }
        } else {
          prefix = await scope.allocate(tx);
        }
        layer = last ? bytes(create.layer ?? "") : Buffer.alloc(0);
        tx.set(link, prefix);
        tx.set(scope.nodes.pack([prefix, LAYER]), layer);
      }
      found = {
        scope,
        prefix,
        layer,
        link,
        node: scope.nodes.subspace([prefix]),
      };
      if (!last && layer.equals(PARTITION)) {
        scope = partition(prefix);
        await scope.check(tx);
        parent = scope.root;
      } else {
        parent = found.node;
      }
    }
    return found;
  }

  #access(
    context: Context,
    path: DirectoryPath,
    mode: "create" | "open" | "both",
    options: CreateDirectoryOptions,
  ): Promise<Directory> {
    const names = pathOf(path);
    const captured: CreateDirectoryOptions = {};
    if (options.layer !== undefined) {
      captured.layer = bytes(options.layer);
    }
    if (mode === "create" && options.prefix !== undefined) {
      captured.prefix = keyBytes(options.prefix);
    }
    return run(context, async (tx) => {
      if (mode === "create" && (await this.#walk(tx, names))) {
        throw new DirectoryError("Directory already exists");
      }
      const node = await this.#walk(
        tx,
        names,
        mode === "open" ? undefined : captured,
      );
      if (!node) {
        throw new DirectoryError("Directory does not exist");
      }
      if (
        captured.layer !== undefined &&
        !node.layer.equals(bytes(captured.layer))
      ) {
        throw new DirectoryError("Directory layer mismatch");
      }
      return Directory.fromNode(this, names, node);
    });
  }
  createOrOpen(
    context: Context,
    path: DirectoryPath,
    options: DirectoryOptions = {},
  ): Promise<Directory> {
    return this.#access(context, path, "both", options);
  }
  create(
    context: Context,
    path: DirectoryPath,
    options: CreateDirectoryOptions = {},
  ): Promise<Directory> {
    return this.#access(context, path, "create", options);
  }
  open(
    context: Context,
    path: DirectoryPath,
    options: DirectoryOptions = {},
  ): Promise<Directory> {
    return this.#access(context, path, "open", options);
  }
  exists(context: Context, path: DirectoryPath = []): Promise<boolean> {
    const names = pathOf(path, true);
    return run(context, async (tx) => {
      if (names.length) {
        return !!(await this.#walk(tx, names));
      }
      await this.#scope.check(tx);
      return true;
    });
  }

  async #parent(
    tx: Transaction,
    path: string[],
  ): Promise<{ scope: Scope; node: Subspace }> {
    if (!path.length) {
      await this.#scope.check(tx);
      return { scope: this.#scope, node: this.#scope.root };
    }
    const node = await this.#walk(tx, path);
    if (!node) {
      throw new DirectoryError("Directory does not exist");
    }
    if (!node.layer.equals(PARTITION)) {
      return node;
    }
    const scope = partition(node.prefix);
    await scope.check(tx);
    return { scope, node: scope.root };
  }

  list(context: Context, path: DirectoryPath = []): Promise<string[]> {
    const names = pathOf(path, true);
    return run(context, async (tx) => {
      const parent = await this.#parent(tx, names);
      const subdirs = parent.node.subspace([0]);
      const { begin, end } = subdirs.range();
      return (await tx.getRange(begin, end)).map((row) => {
        const name = subdirs.unpack(row.key)[0];
        if (typeof name !== "string") {
          throw new DirectoryError("Invalid directory name");
        }
        return name;
      });
    });
  }

  move(
    context: Context,
    source: DirectoryPath,
    destination: DirectoryPath,
  ): Promise<Directory> {
    const from = pathOf(source),
      to = pathOf(destination);
    if (from.every((part, i) => part === to[i])) {
      throw new DirectoryError("Destination lies inside source");
    }
    return run(context, async (tx) => {
      const node = await this.#walk(tx, from);
      if (!node) {
        throw new DirectoryError("Source directory does not exist");
      }
      const parent = await this.#parent(tx, to.slice(0, -1));
      if (!parent.scope.nodes.prefix.equals(node.scope.nodes.prefix)) {
        throw new DirectoryError("Move must stay within one partition");
      }
      const link = parent.node.pack([0, to[to.length - 1]!]);
      if (await tx.get(link)) {
        throw new DirectoryError("Destination directory already exists");
      }
      await node.scope.check(tx, true);
      tx.set(link, node.prefix);
      tx.clear(node.link);
      return Directory.fromNode(this, to, node);
    });
  }

  #remove(
    context: Context,
    path: DirectoryPath,
    required: boolean,
  ): Promise<boolean> {
    const names = pathOf(path);
    return run(context, async (tx) => {
      const node = await this.#walk(tx, names);
      if (!node) {
        if (required) {
          throw new DirectoryError("Directory does not exist");
        }
        return false;
      }
      await node.scope.check(tx, true);
      const pending = [node.prefix],
        seen = new Set<string>();
      while (pending.length) {
        const prefix = pending.pop()!;
        const id = prefix.toString("hex");
        if (
          !prefix.length ||
          seen.has(id) ||
          startsWith(prefix, node.scope.nodes.prefix) ||
          startsWith(node.scope.nodes.prefix, prefix)
        ) {
          throw new DirectoryError("Invalid directory tree");
        }
        seen.add(id);
        const subspace = node.scope.nodes.subspace([prefix]);
        const children = subspace.range([0]);
        for (const child of await tx.getRange(children.begin, children.end)) {
          pending.push(child.value);
        }
        tx.clearPrefix(prefix);
        const metadata = subspace.range();
        tx.clearRange(metadata.begin, metadata.end);
      }
      tx.clear(node.link);
      return true;
    });
  }
  async remove(context: Context, path: DirectoryPath): Promise<void> {
    await this.#remove(context, path, true);
  }
  removeIfExists(context: Context, path: DirectoryPath): Promise<boolean> {
    return this.#remove(context, path, false);
  }
}

export const directory = new DirectoryLayer();

export type { Context as DirectoryContext };
