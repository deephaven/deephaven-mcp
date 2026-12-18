import type {
  QuickJSContext,
  QuickJSHandle,
  QuickJSRuntime,
} from "quickjs-emscripten-core";
import { DhError, messageOf } from "../errors.ts";
import {
  Adapter,
  adapterMembers,
  PluginTypeError,
  typeNameOf,
} from "./adapter.ts";
import shimSource from "./shim.js" with { type: "text" };

// Bun imports it as text; tsc only knows it as a module.
const SHIM_SOURCE = shimSource as unknown as string;

/** What the bridge needs from the sandbox that owns it. */
export interface BridgeOwner {
  readonly packageName: string;
  readonly signal: AbortSignal;
  readonly maxProxies: number;
  readonly closed: boolean;
  /** Runs `work`, which enters plugin code, as one timed stretch. */
  enter<T>(work: () => T): T;
  /** Runs the plugin's pending promise jobs. */
  runJobs(): void;
  /** Ends the plugin's run with `error`. */
  fail(error: DhError): void;
}

type ShimFunction =
  | "defineType"
  | "proxy"
  | "classify"
  | "refOf"
  | "keysOf"
  | "signal"
  | "typeError"
  | "error";

const SHIM_FUNCTIONS: ShimFunction[] = [
  "defineType",
  "proxy",
  "classify",
  "refOf",
  "keysOf",
  "signal",
  "typeError",
  "error",
];

/** What the shim's `classify` says a plugin value is. */
const Kind = { Other: 0, Proxy: 1, Array: 2, Plain: 3 } as const;
type Kind = (typeof Kind)[keyof typeof Kind];

/**
 * Passes values between `dh` and one plugin's QuickJS context, by the rules in
 * the design's "Values passed to and from plugins": plain data is copied,
 * adapters become proxies, and functions and promises are wrapped.
 */
export class Bridge {
  readonly #vm: QuickJSContext;
  readonly #owner: BridgeOwner;
  readonly #shim = new Map<ShimFunction, QuickJSHandle>();
  readonly #definedTypes = new Set<string>();
  /** Plugin functions dh holds, such as event listeners; released at dispose. */
  readonly #retained = new Set<QuickJSHandle>();
  #proxies = 0;

  constructor(runtime: QuickJSRuntime, vm: QuickJSContext, owner: BridgeOwner) {
    this.#vm = vm;
    this.#owner = owner;
    this.#countProxies(runtime);
    this.#installShim();
  }

  /** Proxies currently held by the plugin. */
  get proxies(): number {
    return this.#proxies;
  }

  /** Releases what dh holds of the plugin. */
  dispose(): void {
    for (const handle of [...this.#retained, ...this.#shim.values()]) {
      if (handle.alive) handle.dispose();
    }
    this.#retained.clear();
    this.#shim.clear();
  }

  /** `value` as the plugin should get it; `where` names its source in errors. */
  toPlugin(value: unknown, where: string): QuickJSHandle {
    const vm = this.#vm;
    switch (typeof value) {
      case "undefined":
        return vm.undefined;
      case "boolean":
        return value ? vm.true : vm.false;
      case "number":
        return vm.newNumber(value);
      case "string":
        return vm.newString(value);
      case "bigint":
        return vm.newBigInt(value);
      case "function":
        return this.#functionToPlugin(
          value as (...args: unknown[]) => unknown,
          where,
        );
      case "object":
        return value === null ? vm.null : this.#objectToPlugin(value, where);
      default:
        throw cantUse(where);
    }
  }

  /** Converts each of `values`; if one fails, releases the rest. */
  toPluginAll(values: unknown[], where: string): QuickJSHandle[] {
    const handles: QuickJSHandle[] = [];
    try {
      for (const value of values) handles.push(this.toPlugin(value, where));
      return handles;
    } catch (e) {
      for (const h of handles) if (h.alive) h.dispose();
      throw e;
    }
  }

  /** The value the plugin passed, as dh should use it; `where` names the receiver in errors. */
  toHost(handle: QuickJSHandle, where: string): unknown {
    const vm = this.#vm;
    switch (vm.typeof(handle)) {
      case "undefined":
        return undefined;
      case "boolean":
      case "number":
      case "string":
        return vm.dump(handle);
      case "bigint":
        return vm.getBigInt(handle);
      case "function":
        return this.#pluginFunction(handle);
      case "object":
        return this.#objectToHost(handle, where);
      default:
        throw wasGiven(where);
    }
  }

  #objectToPlugin(value: object, where: string): QuickJSHandle {
    if (value instanceof Adapter) return this.#proxy(value);
    if (value instanceof AbortSignal) return this.#callShim("signal", []);
    if (value instanceof Promise) return this.#promiseToPlugin(value, where);
    if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
      const items = Array.from(value as unknown as ArrayLike<number | bigint>);
      return this.#fill(this.#vm.newArray(), Object.entries(items), where);
    }
    if (Array.isArray(value)) {
      return this.#fill(this.#vm.newArray(), Object.entries(value), where);
    }
    if (isPlainObject(value)) {
      return this.#fill(this.#vm.newObject(), Object.entries(value), where);
    }
    throw cantUse(where);
  }

  /** Sets each entry on `container`, converted; releases it if one fails. */
  #fill(
    container: QuickJSHandle,
    entries: [string, unknown][],
    where: string,
  ): QuickJSHandle {
    try {
      for (const [key, value] of entries) {
        const item = this.toPlugin(value, where);
        this.#vm.setProp(container, key, item);
        item.dispose();
      }
      return container;
    } catch (e) {
      container.dispose();
      throw e;
    }
  }

  #promiseToPlugin(promise: Promise<unknown>, where: string): QuickJSHandle {
    const deferred = this.#vm.newPromise();
    const settle = (produce: () => QuickJSHandle) => {
      if (this.#owner.closed) return;
      try {
        const value = produce();
        deferred.resolve(value);
        value.dispose();
      } catch (e) {
        const error = this.#asVmError(e);
        deferred.reject(error);
        error.dispose();
      }
      deferred.dispose();
      this.#owner.runJobs();
    };
    promise.then(
      (value) => settle(() => this.toPlugin(value, where)),
      (reason) =>
        settle(() => {
          throw new Error(messageOf(reason));
        }),
    );
    return deferred.handle;
  }

  /** A plugin function that calls `fn`, a function of dh's. */
  #functionToPlugin(
    fn: (...args: unknown[]) => unknown,
    where: string,
  ): QuickJSHandle {
    // A function's own name says more than the call that returned it.
    const label = fn.name || where;
    return this.#vm.newFunction(fn.name, (...args) =>
      this.#hostCall(() => {
        const hostArgs = args.map((a) => this.toHost(a, label));
        return this.toPlugin(
          runJsApi(() => fn(...hostArgs)),
          label,
        );
      }),
    );
  }

  #objectToHost(handle: QuickJSHandle, where: string): unknown {
    const vm = this.#vm;
    if (vm.eq(handle, vm.null)) return null;
    // The shim passes a proxy argument as its host reference.
    const ref = vm.toHostRef<object>(handle);
    if (ref) {
      const adapter = ref.value;
      ref.dispose();
      if (adapter instanceof Adapter) return adapter;
      throw wasGiven(where);
    }
    switch (this.#classify(handle, where)) {
      case Kind.Proxy: {
        const proxyRef = this.#callShim("refOf", [handle.dup()]);
        try {
          return vm.unwrapHostRef<Adapter>(proxyRef);
        } finally {
          proxyRef.dispose();
        }
      }
      case Kind.Array: {
        const lengthHandle = vm.getProp(handle, "length");
        const length = vm.getNumber(lengthHandle);
        lengthHandle.dispose();
        return Array.from({ length }, (_, i) =>
          this.#propToHost(handle, i, where),
        );
      }
      case Kind.Plain: {
        const keys = this.#callShim("keysOf", [handle.dup()]);
        const names = vm.dump(keys) as string[];
        keys.dispose();
        return Object.fromEntries(
          names.map((name) => [name, this.#propToHost(handle, name, where)]),
        );
      }
      default:
        throw wasGiven(where);
    }
  }

  #propToHost(
    handle: QuickJSHandle,
    key: string | number,
    where: string,
  ): unknown {
    const item = this.#vm.getProp(handle, key);
    try {
      return this.toHost(item, where);
    } finally {
      item.dispose();
    }
  }

  #classify(handle: QuickJSHandle, where: string): Kind {
    try {
      const kind = this.#callShim("classify", [handle.dup()]);
      const value = this.#vm.getNumber(kind);
      kind.dispose();
      return value as Kind;
    } catch {
      throw wasGiven(where);
    }
  }

  /** A host function that calls the plugin function `handle`. */
  #pluginFunction(handle: QuickJSHandle): (...args: unknown[]) => unknown {
    const fn = handle.dup();
    this.#retained.add(fn);
    return (...args: unknown[]) => {
      // Events that arrive after the command are dropped.
      if (this.#owner.closed || !fn.alive) return undefined;
      try {
        return this.#callPlugin(fn, args);
      } catch (e) {
        // Nothing in the plugin can catch it, so the run fails.
        this.#owner.fail(
          e instanceof DhError ? e : new DhError("plugin_failed", messageOf(e)),
        );
        return undefined;
      }
    };
  }

  #callPlugin(fn: QuickJSHandle, args: unknown[]): unknown {
    const where = "callback";
    const argHandles = this.toPluginAll(args, where);
    const result = this.#owner.enter(() =>
      this.#vm.callFunction(fn, this.#vm.undefined, ...argHandles),
    );
    for (const h of argHandles) if (h.alive) h.dispose();
    this.#owner.runJobs();
    if (result.error) {
      const thrown = this.#vm.dump(result.error);
      result.error.dispose();
      throw new DhError("plugin_failed", messageOf(thrown));
    }
    try {
      return this.toHost(result.value, where);
    } finally {
      result.value.dispose();
    }
  }

  /** A proxy in the plugin for `adapter`. */
  #proxy(adapter: Adapter): QuickJSHandle {
    if (this.#proxies >= this.#owner.maxProxies) {
      const error = new DhError(
        "plugin_failed",
        `${this.#owner.packageName}: more than ${this.#owner.maxProxies} JS API objects in use`,
      );
      this.#owner.fail(error);
      throw error;
    }
    const typeName = this.#defineType(adapter);
    const ref = this.#vm.newHostRef(adapter);
    const proxy = this.#callShim("proxy", [
      ref.handle,
      this.#vm.newString(typeName),
    ]);
    this.#proxies++;
    return proxy;
  }

  /** Tells the shim, once per adapter type, which members its proxies have. */
  #defineType(adapter: Adapter): string {
    const typeName = typeNameOf(adapter);
    if (this.#definedTypes.has(typeName)) return typeName;
    const { methods, properties } = adapterMembers(
      adapter.constructor as typeof Adapter,
    );
    this.#callShim("defineType", [
      this.#vm.newString(typeName),
      this.#stringArray(methods),
      this.#stringArray(properties),
    ]).dispose();
    this.#definedTypes.add(typeName);
    return typeName;
  }

  #stringArray(items: string[]): QuickJSHandle {
    return this.#fill(this.#vm.newArray(), Object.entries(items), "");
  }

  /** The host side of a proxy's property read. */
  #get(ref: QuickJSHandle, prop: string): QuickJSHandle {
    const adapter = this.#vm.unwrapHostRef<Adapter>(ref);
    const where = `${typeNameOf(adapter)}.${prop}`;
    const value = runJsApi(
      () => (adapter as unknown as Record<string, unknown>)[prop],
    );
    return this.toPlugin(value, where);
  }

  /** The host side of a proxy's method call. */
  #call(
    ref: QuickJSHandle,
    prop: string,
    args: QuickJSHandle[],
  ): QuickJSHandle {
    const adapter = this.#vm.unwrapHostRef<Adapter>(ref);
    const where = `${typeNameOf(adapter)}.${prop}`;
    const hostArgs = args.map((arg) => this.toHost(arg, where));
    const method = (
      adapter as unknown as Record<string, (...a: unknown[]) => unknown>
    )[prop];
    const result = runJsApi(() => method?.apply(adapter, hostArgs));
    return this.toPlugin(result, where);
  }

  /** A host error as an error in the plugin's context. */
  #asVmError(e: unknown): QuickJSHandle {
    const kind = e instanceof PluginTypeError ? "typeError" : "error";
    return this.#callShim(kind, [this.#vm.newString(messageOf(e))]);
  }

  /** Calls a shim function, releasing `args`. */
  #callShim(name: ShimFunction, args: QuickJSHandle[]): QuickJSHandle {
    try {
      const fn = this.#shim.get(name);
      if (!fn) throw new Error(`shim function ${name} is missing`);
      return this.#vm.unwrapResult(
        this.#vm.callFunction(fn, this.#vm.undefined, ...args),
      );
    } finally {
      for (const a of args) if (a.alive) a.dispose();
    }
  }

  /** Counts proxies as the plugin drops them, through the runtime's host references. */
  #countProxies(runtime: QuickJSRuntime): void {
    // quickjs-emscripten (pinned) frees a host reference the moment its guest
    // object is freed, through this private map; it has no public hook.
    const refs = (runtime as unknown as { hostRefs: HostRefs }).hostRefs;
    const remove = refs.delete.bind(refs);
    refs.delete = (id) => {
      if (refs.get(id) instanceof Adapter) this.#proxies--;
      remove(id);
    };
  }

  #installShim(): void {
    const vm = this.#vm;
    const host = vm.newObject();
    const functions: [string, QuickJSHandle][] = [
      [
        "get",
        vm.newFunction("get", (ref, prop) =>
          this.#hostCall(() => this.#get(ref, vm.getString(prop))),
        ),
      ],
      [
        "call",
        vm.newFunction("call", (ref, prop, ...args) =>
          this.#hostCall(() => this.#call(ref, vm.getString(prop), args)),
        ),
      ],
      [
        "aborted",
        vm.newFunction("aborted", () =>
          this.#owner.signal.aborted ? vm.true : vm.false,
        ),
      ],
    ];
    for (const [name, fn] of functions) {
      vm.setProp(host, name, fn);
      fn.dispose();
    }
    vm.setProp(vm.global, "__dh", host);
    host.dispose();
    const exports = vm.unwrapResult(vm.evalCode(SHIM_SOURCE, "dh-shim.js"));
    for (const name of SHIM_FUNCTIONS) {
      this.#shim.set(name, vm.getProp(exports, name));
    }
    exports.dispose();
  }

  /** Runs a proxy's host side, turning what it throws into an error in the plugin. */
  #hostCall(
    work: () => QuickJSHandle,
  ): QuickJSHandle | { error: QuickJSHandle } {
    try {
      return work();
    } catch (e) {
      return { error: this.#asVmError(e) };
    }
  }
}

interface HostRefs {
  get(id: unknown): unknown;
  delete(id: unknown): void;
}

/** Runs JS API work; its errors reach the plugin as `Error`s with the same message. */
function runJsApi<T>(work: () => T): T {
  try {
    return work();
  } catch (e) {
    if (e instanceof PluginTypeError || e instanceof DhError) throw e;
    throw new Error(messageOf(e));
  }
}

function cantUse(where: string): PluginTypeError {
  return new PluginTypeError(`${where} returned a value plugins can't use`);
}

function wasGiven(where: string): PluginTypeError {
  return new PluginTypeError(`${where} was given a value it can't use`);
}

function isPlainObject(value: object): boolean {
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}
