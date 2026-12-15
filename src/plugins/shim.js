// Runs in each plugin's QuickJS context before the plugin, as a script. It
// takes dh's host functions from `__dh` and removes them from the global
// object, so only these closures can call them. It's no more trusted than the
// plugin: the host checks everything these functions pass it.
(() => {
  const host = globalThis.__dh;
  delete globalThis.__dh;

  const REF = Symbol("ref");
  const types = new Map();

  function denied(type, prop) {
    return new TypeError(
      `${type.name}.${String(prop)} is not available to plugins`,
    );
  }

  /** Registers a proxy type: its name in messages, methods and properties. */
  function defineType(name, methods, props) {
    types.set(name, { name, methods: new Set(methods), props: new Set(props) });
  }

  /** A proxy argument as its host reference, which the host reads directly. */
  function unref(arg) {
    return (typeof arg === "object" && arg !== null && arg[REF]) || arg;
  }

  /** A proxy for the host value behind `ref`, a host reference. */
  function proxy(ref, typeName) {
    const type = types.get(typeName);
    const methods = Object.create(null);
    return new Proxy(Object.create(null), {
      get(_, prop) {
        if (prop === REF) return ref;
        if (typeof prop !== "string") return undefined;
        if (type.methods.has(prop)) {
          methods[prop] ??= (...args) =>
            host.call(ref, prop, ...args.map(unref));
          return methods[prop];
        }
        if (type.props.has(prop)) return host.get(ref, prop);
        // Promise resolution looks for `then` on every value.
        if (prop === "then") return undefined;
        throw denied(type, prop);
      },
      has(_, prop) {
        return type.methods.has(prop) || type.props.has(prop);
      },
      set(_, prop) {
        throw denied(type, prop);
      },
      defineProperty(_, prop) {
        throw denied(type, prop);
      },
      deleteProperty(_, prop) {
        throw denied(type, prop);
      },
      ownKeys: () => [],
      getOwnPropertyDescriptor: () => undefined,
      getPrototypeOf: () => null,
      setPrototypeOf: () => false,
    });
  }

  /** How the host should read `value`: 1 a proxy, 2 an array, 3 a plain object, 0 anything else. */
  function classify(value) {
    if (value[REF] !== undefined) return 1;
    if (Array.isArray(value)) return 2;
    const proto = Object.getPrototypeOf(value);
    return proto === Object.prototype || proto === null ? 3 : 0;
  }

  return {
    defineType,
    proxy,
    classify,
    refOf: (value) => value[REF],
    keysOf: (value) => Object.keys(value),
    signal: () => ({
      get aborted() {
        return host.aborted();
      },
    }),
    typeError: (message) => new TypeError(message),
    error: (message) => new Error(message),
  };
})();
