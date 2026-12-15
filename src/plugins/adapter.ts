/**
 * What adapters share with the sandbox they're handed to: listener cleanup,
 * run when the command ends.
 */
export class AdapterScope {
  readonly #removers = new Set<() => unknown>();

  /** Registers a listener's remover; returns a remover that also unregisters it. */
  track(remove: () => unknown): () => void {
    this.#removers.add(remove);
    return () => {
      this.#removers.delete(remove);
      remove();
    };
  }

  /** Removes every listener still registered; returns what failed. */
  dispose(): unknown[] {
    const failures: unknown[] = [];
    for (const remove of this.#removers) {
      try {
        remove();
      } catch (e) {
        failures.push(e);
      }
    }
    this.#removers.clear();
    return failures;
  }
}

/**
 * Exposes an explicit subset of one JS API type to plugins. A plugin can use
 * the getters and methods a subclass defines, and nothing else. Keep state in
 * `#private` fields, and helpers in static or module functions: anything on
 * the prototype is exposed.
 */
export abstract class Adapter {
  /** The JS API type's name, for messages, such as `Table`. */
  static readonly typeName: string;

  constructor(readonly scope: AdapterScope) {}
}

/** Thrown for a member or value plugins can't use; a `TypeError` in the plugin. */
export class PluginTypeError extends Error {}

/** `<Class>.<member> was given a value it can't use`. */
export function cantTake(adapter: Adapter, member: string): PluginTypeError {
  return new PluginTypeError(
    `${typeNameOf(adapter)}.${member} was given a value it can't use`,
  );
}

export function typeNameOf(adapter: Adapter): string {
  return (adapter.constructor as typeof Adapter).typeName;
}

/** The members a plugin can use on an adapter class's instances. */
export interface AdapterMembers {
  methods: string[];
  properties: string[];
}

const membersCache = new WeakMap<object, AdapterMembers>();

/** The getters and methods `cls` and its bases below {@link Adapter} define. */
export function adapterMembers(
  cls: abstract new (...args: never[]) => Adapter,
): AdapterMembers {
  const cached = membersCache.get(cls);
  if (cached) return cached;
  const members: AdapterMembers = { methods: [], properties: [] };
  const seen = new Set<string>(["constructor"]);
  for (
    let p = cls.prototype;
    p && p !== Adapter.prototype;
    p = Object.getPrototypeOf(p)
  ) {
    for (const [name, d] of Object.entries(
      Object.getOwnPropertyDescriptors(p),
    )) {
      if (seen.has(name)) continue;
      seen.add(name);
      if (typeof d.value === "function") members.methods.push(name);
      else if (d.get) members.properties.push(name);
    }
  }
  membersCache.set(cls, members);
  return members;
}

/**
 * `true` when adapter `A` defines only members of JS API type `T`; otherwise
 * the names it defines that `T` lacks. Each adapter declares
 * `static readonly checked: OnlyJsApiMembers<Self, dh.Type> = true`, so `tsc`
 * catches drift from the published types.
 */
export type OnlyJsApiMembers<A, T> = [
  Exclude<keyof A, keyof Adapter | keyof T>,
] extends [never]
  ? true
  : Exclude<keyof A, keyof Adapter | keyof T>;
