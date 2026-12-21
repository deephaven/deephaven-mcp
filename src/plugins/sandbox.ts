import variant from "@jitl/quickjs-wasmfile-release-sync";
import wasmPath from "@jitl/quickjs-wasmfile-release-sync/wasm" with {
  type: "file",
};
import {
  newQuickJSWASMModuleFromVariant,
  newVariant,
  type QuickJSContext,
  type QuickJSHandle,
  type QuickJSRuntime,
} from "quickjs-emscripten-core";
import type { CommandLifecycle } from "../cli/lifecycle.ts";
import { debugEnabled } from "../debug.ts";
import { DhError, interruptedError, messageOf, timeoutMs } from "../errors.ts";
import { AdapterScope } from "./adapter.ts";
import { Bridge, type BridgeOwner } from "./bridge.ts";

/** What one plugin runtime may use. */
export interface SandboxLimits {
  memoryBytes: number;
  stackBytes: number;
  /** JS API proxies the plugin may hold at once. */
  proxies: number;
  /** How long plugin code may run without waiting. */
  timeoutMs: number;
}

export interface SandboxOptions {
  /** The plugin's npm package name, for messages. */
  packageName: string;
  signal: AbortSignal;
  /** Overrides, for tests. */
  limits?: Partial<SandboxLimits>;
}

const MIB = 1024 * 1024;

function defaultLimits(): SandboxLimits {
  return {
    memoryBytes: 256 * MIB,
    stackBytes: MIB,
    proxies: 100_000,
    timeoutMs: timeoutMs(),
  };
}

let wasmModule: Promise<WebAssembly.Module> | undefined;

/** QuickJS's WebAssembly, compiled once per process; embedded in the compiled `dh`. */
function quickJsModule(): Promise<WebAssembly.Module> {
  wasmModule ??= Bun.file(wasmPath)
    .arrayBuffer()
    .then((bytes) => WebAssembly.compile(bytes));
  return wasmModule;
}

/**
 * Starts a sandbox for one plugin and registers its cleanup with `lifecycle`,
 * so sandboxes are shut down newest first when the command ends.
 */
export async function startPluginSandbox(
  lifecycle: CommandLifecycle,
  options: Omit<SandboxOptions, "signal">,
): Promise<PluginSandbox> {
  const sandbox = await PluginSandbox.create({
    ...options,
    signal: lifecycle.signal,
  });
  lifecycle.onCleanup(() => sandbox.dispose());
  return sandbox;
}

/**
 * One plugin's QuickJS runtime. Each has its own WebAssembly instance, so a
 * plugin that crashes its instance can't affect another.
 */
export class PluginSandbox implements BridgeOwner {
  readonly packageName: string;
  readonly signal: AbortSignal;
  readonly maxProxies: number;
  /** Give it to each adapter handed to this plugin. */
  readonly scope = new AdapterScope();
  readonly #limits: SandboxLimits;
  readonly #runtime: QuickJSRuntime;
  readonly #vm: QuickJSContext;
  readonly #bridge: Bridge;
  #exports?: QuickJSHandle;
  #stretchStart = performance.now();
  #failure?: DhError;
  #failed: { promise: Promise<never>; reject: (e: DhError) => void };
  #closed = false;
  /** The instance crashed the host's stack; it can't be touched again. */
  #poisoned = false;

  static async create(options: SandboxOptions): Promise<PluginSandbox> {
    const quickJs = await newQuickJSWASMModuleFromVariant(
      newVariant(variant, { wasmModule: await quickJsModule() }),
    );
    return new PluginSandbox(quickJs.newRuntime(), options);
  }

  private constructor(runtime: QuickJSRuntime, options: SandboxOptions) {
    this.packageName = options.packageName;
    this.signal = options.signal;
    this.#limits = { ...defaultLimits(), ...options.limits };
    this.maxProxies = this.#limits.proxies;
    this.#runtime = runtime;
    runtime.setMemoryLimit(this.#limits.memoryBytes);
    runtime.setMaxStackSize(this.#limits.stackBytes);
    runtime.setInterruptHandler(() => this.#shouldInterrupt());
    this.#vm = runtime.newContext();
    this.#bridge = new Bridge(runtime, this.#vm, this);
    const { promise, reject } = Promise.withResolvers<never>();
    // Only raced against; never awaited on its own.
    promise.catch(() => {});
    this.#failed = { promise, reject };
  }

  get closed(): boolean {
    return this.#closed;
  }

  /** JS API proxies the plugin holds now. */
  get proxies(): number {
    return this.#bridge.proxies;
  }

  /** Evaluates the plugin's module. It can't import anything. */
  async load(source: string, fileName: string): Promise<void> {
    const result = this.enter(() =>
      this.#vm.evalCode(source, fileName, { type: "module" }),
    );
    const namespace = await this.#settled(this.#unwrap(result));
    this.#exports = namespace;
  }

  /**
   * Calls the function at `path` in the module's default export, such as
   * `["views", "table", "json"]`, with `args` passed as the design says.
   * Resolves to its result, also passed back by those rules.
   */
  async call(path: string[], args: unknown[]): Promise<unknown> {
    const exports = this.#exports;
    if (!exports) throw new Error("call before load");
    const label = path.join(".");
    const { fn, self } = this.#lookup(exports, ["default", ...path]);
    try {
      const argHandles = this.#bridge.toPluginAll(args, label);
      const result = this.enter(() =>
        this.#vm.callFunction(fn, self, ...argHandles),
      );
      for (const h of argHandles) if (h.alive) h.dispose();
      const value = await this.#settled(this.#unwrap(result));
      try {
        return this.#bridge.toHost(value, label);
      } finally {
        value.dispose();
      }
    } finally {
      fn.dispose();
      self.dispose();
    }
  }

  /** Whether the module's default export has a function at `path`. */
  hasFunction(path: string[]): boolean {
    const exports = this.#exports;
    if (!exports) throw new Error("hasFunction before load");
    try {
      const { fn, self } = this.enter(() =>
        this.#lookup(exports, ["default", ...path]),
      );
      fn.dispose();
      self.dispose();
      return true;
    } catch (e) {
      if (
        e instanceof DhError &&
        e.code === "plugin_failed" &&
        !this.#failure
      ) {
        return false;
      }
      throw e;
    }
  }

  /** Removes the plugin's listeners, releases its proxies and shuts its runtime down. */
  dispose(): void {
    if (this.#closed) return;
    this.#closed = true;
    const failures = this.scope.dispose();
    this.#bridge.dispose();
    // After a failure or Ctrl-C, plugin calls can be cut off holding handles,
    // and QuickJS aborts on freeing a runtime that still has objects. The
    // instance is this sandbox's alone, so it's dropped instead.
    if (!this.#poisoned && !this.#failure && !this.signal.aborted) {
      this.#exports?.dispose();
      this.#vm.dispose();
      this.#runtime.dispose();
    }
    if (failures.length) {
      throw new Error(
        `${this.packageName}: removing listeners failed: ${failures.map(messageOf).join("; ")}`,
      );
    }
  }

  enter<T>(work: () => T): T {
    if (this.#poisoned || this.#closed) {
      throw this.#failure ?? new Error(`${this.packageName}: runtime closed`);
    }
    this.#stretchStart = performance.now();
    try {
      return work();
    } catch (e) {
      // Plugin recursion can exhaust the host's own stack before QuickJS's
      // limit; the instance is then unusable.
      if (e instanceof RangeError) {
        this.#poisoned = true;
        this.fail(this.#recursionError());
        throw this.#failure;
      }
      throw e;
    }
  }

  runJobs(): void {
    if (this.#closed || this.#poisoned) return;
    const result = this.enter(() => this.#runtime.executePendingJobs());
    if (result.error) {
      const thrown = this.#vm.dump(result.error);
      result.error.dispose();
      this.fail(this.#pluginError(thrown));
    }
  }

  fail(error: DhError): void {
    if (this.#failure) return;
    this.#failure = error;
    this.#failed.reject(error);
  }

  #shouldInterrupt(): boolean {
    if (this.#failure) return true;
    const elapsed = performance.now() - this.#stretchStart;
    if (elapsed <= this.#limits.timeoutMs) return false;
    this.fail(
      new DhError(
        "plugin_failed",
        `${this.packageName}: plugin code ran for more than ${this.#limits.timeoutMs / 1000} s without yielding`,
      ),
    );
    return true;
  }

  /** A function and its `this` at `path` below `root`. */
  #lookup(
    root: QuickJSHandle,
    path: string[],
  ): { fn: QuickJSHandle; self: QuickJSHandle } {
    let self: QuickJSHandle = root.dup();
    let current: QuickJSHandle = root.dup();
    for (const name of path) {
      const next = this.#vm.getProp(current, name);
      self.dispose();
      self = current;
      current = next;
    }
    if (this.#vm.typeof(current) !== "function") {
      current.dispose();
      self.dispose();
      throw new DhError(
        "plugin_failed",
        `${this.packageName}: ${path.slice(1).join(".")} isn't a function`,
      );
    }
    return { fn: current, self };
  }

  /** The value of a call into the plugin, or its error as a `DhError`. */
  #unwrap(result: ReturnType<QuickJSContext["evalCode"]>): QuickJSHandle {
    if (this.#failure) {
      if ("error" in result && result.error) result.error.dispose();
      else if ("value" in result) result.value.dispose();
      throw this.#failure;
    }
    if (result.error) {
      const thrown = this.#vm.dump(result.error);
      result.error.dispose();
      throw this.#pluginError(thrown);
    }
    return result.value;
  }

  /** `handle`'s value once it settles, if it's a promise; else `handle`. */
  async #settled(handle: QuickJSHandle): Promise<QuickJSHandle> {
    const state = this.#vm.getPromiseState(handle);
    if (state.type === "fulfilled" && state.notAPromise) return handle;
    if (state.type === "fulfilled") state.value.dispose();
    if (state.type === "rejected") state.error.dispose();
    const settled = this.#vm.resolvePromise(handle);
    handle.dispose();
    this.runJobs();
    const aborted = abortPromise(this.signal);
    let won = false;
    try {
      const result = await Promise.race([
        settled.then((r) => {
          won = true;
          return r;
        }),
        this.#failed.promise,
        aborted.promise,
      ]);
      return this.#unwrap(result);
    } finally {
      aborted.dispose();
      // A result that settles after the race was lost is released unused.
      if (!won) {
        settled.then((r) => {
          const late = "error" in r && r.error ? r.error : r.value;
          if (late?.alive && !this.#closed) late.dispose();
        });
      }
    }
  }

  /** What the plugin threw, as the command's error. */
  #pluginError(thrown: unknown): DhError {
    if (this.#failure) return this.#failure;
    const { name, message, stack } = errorParts(thrown);
    // Frames in dh's shim say where dh made the error, not where the plugin was.
    const pluginStack = stack
      ?.split("\n")
      .filter((line) => line.trim() && !line.includes("dh-shim.js"))
      .join("\n");
    if (name === "InternalError" && message === "out of memory") {
      return new DhError(
        "plugin_failed",
        `${this.packageName}: plugin ran out of memory`,
      );
    }
    if (name === "InternalError" && message === "stack overflow") {
      return this.#recursionError();
    }
    if (!pluginStack) return new DhError("plugin_failed", message);
    return new DhError(
      "plugin_failed",
      message,
      debugEnabled()
        ? `Plugin stack:\n${pluginStack}`
        : "Rerun with `DH_CLI_DEBUG=1` for the plugin's stack.",
    );
  }

  #recursionError(): DhError {
    return new DhError(
      "plugin_failed",
      `${this.packageName}: plugin code recursed too deeply`,
    );
  }
}

function errorParts(thrown: unknown): {
  name?: string;
  message: string;
  stack?: string;
} {
  if (thrown && typeof thrown === "object" && "message" in thrown) {
    const { name, message, stack } = thrown as Record<string, unknown>;
    return {
      name: typeof name === "string" ? name : undefined,
      message: String(message),
      stack: typeof stack === "string" && stack ? stack : undefined,
    };
  }
  return { message: messageOf(thrown) };
}

/** Rejects with a `cancelled` error once `signal` aborts. */
function abortPromise(signal: AbortSignal): {
  promise: Promise<never>;
  dispose: () => void;
} {
  const { promise, reject } = Promise.withResolvers<never>();
  promise.catch(() => {});
  const onAbort = () => reject(interruptedError(signal.reason));
  if (signal.aborted) onAbort();
  else signal.addEventListener("abort", onAbort, { once: true });
  return {
    promise,
    dispose: () => signal.removeEventListener("abort", onAbort),
  };
}
