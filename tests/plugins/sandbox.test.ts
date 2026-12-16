import { afterEach, describe, expect, it } from "bun:test";
import type { dh } from "@deephaven/jsapi-types";
import { DhError } from "../../src/errors.ts";
import type { AdapterScope } from "../../src/plugins/adapter.ts";
import { TableAdapter } from "../../src/plugins/adapters/table.ts";
import {
  PluginSandbox,
  type SandboxLimits,
} from "../../src/plugins/sandbox.ts";

// Stand-ins for JS API objects, behind the real adapters.
class FakeColumn {
  constructor(
    readonly name: string,
    readonly type: string,
  ) {}
}

class FakeLong {
  constructor(readonly value: string) {}
  asNumber(): number {
    return Number(this.value);
  }
  valueOf(): string {
    return this.value;
  }
  toString(): string {
    return this.value;
  }
}

class FakeTable {
  readonly columns = [
    new FakeColumn("X", "int"),
    new FakeColumn("S", "java.lang.String"),
    new FakeColumn("L", "long"),
  ];
  readonly listeners = new Set<(e: dh.Event<unknown>) => void>();
  closed = false;

  get size(): number {
    return 3;
  }

  async getViewportData() {
    return viewport(3);
  }

  addEventListener(_name: string, callback: (e: dh.Event<unknown>) => void) {
    this.listeners.add(callback);
    return () => this.listeners.delete(callback);
  }

  emit(): void {
    for (const l of this.listeners) l({ type: "updated", detail: viewport(2) });
  }

  close(): void {
    this.closed = true;
  }

  /** On the JS API; its adapter leaves it out. */
  setTotalsConfig(): void {}
}

/** Not an adapter. */
class FakeSecret {}

function viewport(size: number) {
  const rows = Array.from({ length: size }, (_, i) => ({
    get: (column: FakeColumn) =>
      ({ X: i, S: `row ${i}`, L: new FakeLong(`${i}000000000000`) })[
        column.name
      ],
  }));
  return { offset: 0, rows };
}

/** A table adapter over `fake`, for a sandbox's `scope`. */
function tableFor(scope: AdapterScope, fake = new FakeTable()): TableAdapter {
  return new TableAdapter(scope, fake as unknown as dh.Table);
}

const open: PluginSandbox[] = [];

afterEach(() => {
  for (const sandbox of open.splice(0)) sandbox.dispose();
});

async function sandboxFor(
  source: string,
  options: { limits?: Partial<SandboxLimits>; signal?: AbortSignal } = {},
): Promise<PluginSandbox> {
  const sandbox = await PluginSandbox.create({
    packageName: "test-plugin",
    signal: options.signal ?? new AbortController().signal,
    limits: options.limits,
  });
  open.push(sandbox);
  await sandbox.load(source, "plugin.js");
  return sandbox;
}

/** Runs `export default { run }` with `args`, or what `args` makes from the sandbox's scope. */
async function run(
  body: string,
  args: unknown[] | ((scope: AdapterScope) => unknown[]) = [],
  options?: Parameters<typeof sandboxFor>[1],
): Promise<unknown> {
  const sandbox = await sandboxFor(`export default { ${body} };`, options);
  const values = typeof args === "function" ? args(sandbox.scope) : args;
  return await sandbox.call(["run"], values);
}

async function failure(promise: Promise<unknown>): Promise<DhError> {
  try {
    await promise;
  } catch (e) {
    if (e instanceof DhError) return e;
    throw e;
  }
  throw new Error("expected a failure");
}

describe("sandbox-1: no system access", () => {
  it("has no process, require, fetch, Bun, XMLHttpRequest or WebSocket", async () => {
    const names = [
      "process",
      "require",
      "fetch",
      "Bun",
      "XMLHttpRequest",
      "WebSocket",
    ];
    const result = await run(
      `run(names) {
        const g = Function("return this")();
        return names.map((n) => [typeof globalThis[n], typeof g[n]]);
      }`,
      [names],
    );
    expect(result).toEqual(names.map(() => ["undefined", "undefined"]));
  });

  it("fails a static import", async () => {
    const error = await failure(
      sandboxFor(`import fs from "node:fs"; export default { run() {} };`),
    );
    expect(error.code).toBe("plugin_failed");
    expect(error.message).toContain("could not load module 'node:fs'");
  });

  it("rejects a dynamic import", async () => {
    const result = await run(
      `async run() {
        try { await import("node:fs"); return "loaded"; }
        catch (e) { return String(e); }
      }`,
    );
    expect(result).toContain("could not load module");
  });
});

describe("sandbox-2: a table through proxies", () => {
  it("reads columns and a viewport, gets three events, then stops them", async () => {
    const table = new FakeTable();
    const sandbox = await sandboxFor(`
      let remove;
      const seen = [];
      export default {
        async run(table) {
          const names = table.columns.map((c) => c.name);
          const data = await table.getViewportData();
          const rows = data.rows.map((r) => table.columns.map((c) => String(r.get(c))));
          remove = table.addEventListener("updated", (e) => {
            seen.push([e.type, e.detail.rows.length]);
            if (seen.length === 3) remove();
          });
          return { names, size: table.size, rows };
        },
        seen() { return seen; },
      };
    `);
    const result = await sandbox.call(
      ["run"],
      [tableFor(sandbox.scope, table)],
    );
    expect(result).toEqual({
      names: ["X", "S", "L"],
      size: 3,
      rows: [
        ["0", "row 0", "0000000000000"],
        ["1", "row 1", "1000000000000"],
        ["2", "row 2", "2000000000000"],
      ],
    });
    for (let i = 0; i < 5; i++) table.emit();
    expect(await sandbox.call(["seen"], [])).toEqual([
      ["updated", 2],
      ["updated", 2],
      ["updated", 2],
    ]);
    expect(table.listeners.size).toBe(0);
  });
});

describe("sandbox-3: only what adapters expose", () => {
  async function thrown(
    body: string,
    args: (scope: AdapterScope) => unknown[] = () => [],
  ) {
    return await run(
      `run(...args) {
        try { ${body}; return "no error"; }
        catch (e) { return [e instanceof TypeError, e.message]; }
      }`,
      args,
    );
  }

  it("refuses a member that isn't listed", async () => {
    expect(
      await thrown("args[0].setTotalsConfig()", (s) => [tableFor(s)]),
    ).toEqual([true, "Table.setTotalsConfig is not available to plugins"]);
  });

  for (const member of ["constructor", "__proto__", "prototype"]) {
    it(`refuses ${member}`, async () => {
      expect(await thrown(`args[0].${member}`, (s) => [tableFor(s)])).toEqual([
        true,
        `Table.${member} is not available to plugins`,
      ]);
    });
  }

  it("refuses setting a member", async () => {
    expect(await thrown("args[0].size = 1", (s) => [tableFor(s)])).toEqual([
      true,
      "Table.size is not available to plugins",
    ]);
  });

  it("refuses an event that isn't listed", async () => {
    expect(
      await thrown(`args[0].addEventListener("sizechanged", () => {})`, (s) => [
        tableFor(s),
      ]),
    ).toEqual([
      true,
      "Table.addEventListener: event sizechanged is not available to plugins",
    ]);
  });

  it("refuses an adapter's helpers that aren't JS API members", async () => {
    expect(await thrown("args[0].scope", (s) => [tableFor(s)])).toEqual([
      true,
      "Table.scope is not available to plugins",
    ]);
  });
});

describe("sandbox-4: values passed to and from plugins", () => {
  it("passes primitives as they are", async () => {
    const values = ["s", 1.5, true, null, undefined, 2n ** 70n];
    expect(await run("run(...v) { return v; }", values)).toEqual(values);
  });

  it("copies arrays, plain objects and typed arrays", async () => {
    const data = { list: [1, { a: "b" }], bytes: new Uint8Array([1, 2, 255]) };
    const result = await run(
      `run(d) {
        const before = JSON.stringify(d);
        d.list.push(9);
        return [before, Array.isArray(d.bytes)];
      }`,
      [data],
    );
    expect(result).toEqual(['{"list":[1,{"a":"b"}],"bytes":[1,2,255]}', true]);
    expect(data.list).toHaveLength(2);
  });

  it("gives a proxy back to dh as its adapter", async () => {
    let table: TableAdapter | undefined;
    const result = await run("run(t) { return { t }; }", (s) => {
      table = tableFor(s);
      return [table];
    });
    expect(result).toEqual({ t: table });
  });

  it("calls dh's functions and returns their results the same way", async () => {
    const result = await run(
      `async run(ctx) {
        const t = await ctx.fetch("t");
        return [t.size, ctx.add(2, 3), await ctx.later(7)];
      }`,
      (s) => [
        {
          fetch: async () => tableFor(s),
          add: (a: number, b: number) => a + b,
          later: async (x: number) => x * 2,
        },
      ],
    );
    expect(result).toEqual([3, 5, 14]);
  });

  it("calls the plugin's functions from dh", async () => {
    const sandbox = await sandboxFor(
      "export default { run() { return (a, b) => a * b; } };",
    );
    const multiply = (await sandbox.call(["run"], [])) as (
      a: number,
      b: number,
    ) => number;
    expect(multiply(6, 7)).toBe(42);
  });

  it("refuses a value that isn't an adapter or plain data", async () => {
    const result = await run(
      `run(ctx) {
        try { ctx.secret(); return "no error"; }
        catch (e) { return [e instanceof TypeError, e.message]; }
      }`,
      [{ secret: () => new FakeSecret() }],
    );
    expect(result).toEqual([true, "secret returned a value plugins can't use"]);
  });

  it("refuses a plugin value the JS API can't take", async () => {
    const result = await run(
      `run(t) {
        try { t.addEventListener("updated", new Map()); return "no error"; }
        catch (e) { return [e instanceof TypeError, e.message]; }
      }`,
      (s) => [tableFor(s)],
    );
    expect(result).toEqual([
      true,
      "Table.addEventListener was given a value it can't use",
    ]);
  });

  it("releases proxies the plugin drops", async () => {
    const table = new FakeTable();
    const sandbox = await sandboxFor(`
      export default {
        run(t) { for (let i = 0; i < 1000; i++) t.columns; return t.columns.length; },
      };
    `);
    expect(await sandbox.call(["run"], [tableFor(sandbox.scope, table)])).toBe(
      3,
    );
    expect(sandbox.proxies).toBeLessThan(10);
  });
});

describe("sandbox-5: limits", () => {
  it("stops a loop that doesn't yield", async () => {
    const error = await failure(
      run("run() { for (;;) {} }", [], { limits: { timeoutMs: 200 } }),
    );
    expect(error.code).toBe("plugin_failed");
    expect(error.message).toBe(
      "test-plugin: plugin code ran for more than 0.2 s without yielding",
    );
  });

  it("doesn't count time spent waiting on dh", async () => {
    const result = await run(
      "async run(ctx) { await ctx.wait(); return 'done'; }",
      [{ wait: () => Bun.sleep(400) }],
      { limits: { timeoutMs: 200 } },
    );
    expect(result).toBe("done");
  });

  it("stops a plugin that runs out of memory", async () => {
    const error = await failure(
      run(
        "run() { const a = []; for (;;) a.push(new Array(1e5).fill(1)); }",
        [],
        { limits: { memoryBytes: 16 * 1024 * 1024 } },
      ),
    );
    expect(error.message).toBe("test-plugin: plugin ran out of memory");
  });

  it("stops infinite recursion", async () => {
    const error = await failure(run("run() { const f = () => f(); f(); }"));
    expect(error.message).toBe("test-plugin: plugin code recursed too deeply");
  });

  it("stops recursion through native code", async () => {
    const error = await failure(
      run(
        "run() { const o = {}; o.toString = function () { return String(this); }; return String(o); }",
      ),
    );
    expect(error.message).toBe("test-plugin: plugin code recursed too deeply");
  });

  it("stops a plugin holding too many proxies", async () => {
    const error = await failure(
      run(
        "run(t) { const kept = []; for (;;) kept.push(t.columns); }",
        (s) => [tableFor(s)],
        { limits: { proxies: 100 } },
      ),
    );
    expect(error.message).toBe(
      "test-plugin: more than 100 JS API objects in use",
    );
  });

  it("starts new sandboxes after one fails", async () => {
    await failure(run("run() { const f = () => f(); f(); }"));
    expect(await run("run() { return 1 + 1; }")).toBe(2);
  });
});

describe("sandbox-6: errors", () => {
  it("passes a JS API error to the plugin with its message", async () => {
    const result = await run(
      `async run(ctx) {
        try { await ctx.fetch(); }
        catch (e) { return [e instanceof Error, e.message]; }
      }`,
      [
        {
          fetch: async () => Promise.reject(new Error("Table already closed")),
        },
      ],
    );
    expect(result).toEqual([true, "Table already closed"]);
  });

  it("fails with an uncaught error's message, and the stack with DH_CLI_DEBUG=1", async () => {
    const body = "run(ctx) { ctx.fetch(); }";
    const args = [
      {
        fetch: () => {
          throw new Error("no such table");
        },
      },
    ];
    const quiet = await failure(run(body, args));
    expect(quiet.code).toBe("plugin_failed");
    expect(quiet.message).toBe("no such table");
    expect(quiet.hint).toBe(
      "Rerun with `DH_CLI_DEBUG=1` for the plugin's stack.",
    );

    process.env.DH_CLI_DEBUG = "1";
    try {
      const debug = await failure(run(body, args));
      expect(debug.hint).toStartWith("Plugin stack:\n");
      expect(debug.hint).toContain("plugin.js");
    } finally {
      delete process.env.DH_CLI_DEBUG;
    }
  });
});

describe("sandbox-7: Ctrl-C and cleanup", () => {
  it("cancels the run, and the plugin sees ctx.signal.aborted", async () => {
    const controller = new AbortController();
    const seen: boolean[] = [];
    const running = run(
      `async run(ctx) {
        await ctx.wait();
        ctx.record(ctx.signal.aborted);
      }`,
      [
        {
          signal: controller.signal,
          wait: () => Bun.sleep(100),
          record: (aborted: boolean) => seen.push(aborted),
        },
      ],
      { signal: controller.signal },
    );
    setTimeout(() => controller.abort(), 20);
    const error = await failure(running);
    expect(error.code).toBe("cancelled");
    await Bun.sleep(150);
    expect(seen).toEqual([true]);
  });

  it("removes the plugin's listeners when it's disposed", async () => {
    const table = new FakeTable();
    let calls = 0;
    const sandbox = await sandboxFor(`
      export default {
        run(t, ctx) { t.addEventListener("updated", () => ctx.count()); },
      };
    `);
    await sandbox.call(
      ["run"],
      [tableFor(sandbox.scope, table), { count: () => calls++ }],
    );
    table.emit();
    expect(calls).toBe(1);
    sandbox.dispose();
    expect(table.listeners.size).toBe(0);
    table.emit();
    expect(calls).toBe(1);
  });
});

describe("table cells", () => {
  it("wraps a long cell by its column's type, and passes others as they are", async () => {
    const result = await run(
      `async run(t) {
        const [x, s, l] = t.columns;
        const row = (await t.getViewportData()).rows[2];
        return [row.get(x), row.get(s), typeof row.get(l), row.get(l).asNumber(), row.get(l).toString()];
      }`,
      (s) => [tableFor(s)],
    );
    expect(result).toEqual([2, "row 2", "object", 2e12, "2000000000000"]);
  });

  it("refuses a column that isn't a Column proxy", async () => {
    const result = await run(
      `async run(t) {
        const row = (await t.getViewportData()).rows[0];
        try { row.get({ name: "X" }); return "no error"; }
        catch (e) { return [e instanceof TypeError, e.message]; }
      }`,
      (s) => [tableFor(s)],
    );
    expect(result).toEqual([
      true,
      "ViewportRow.get was given a value it can't use",
    ]);
  });
});

describe("sandbox-10: plugins don't share globals", () => {
  it("doesn't show one plugin's global to another", async () => {
    const first = await sandboxFor(
      "export default { run() { globalThis.shared = 1; return typeof shared; } };",
    );
    const second = await sandboxFor(
      "export default { run() { return typeof globalThis.shared; } };",
    );
    expect(await first.call(["run"], [])).toBe("number");
    expect(await second.call(["run"], [])).toBe("undefined");
  });
});
