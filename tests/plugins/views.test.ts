import { afterEach, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { resolve } from "node:path";
import type { Plugin } from "@deephaven/cli-plugin";
import { bundleModule } from "@deephaven/cli-plugin/build";
import { viewSpecs } from "@deephaven/cli-plugin/spec";
import type { dh } from "@deephaven/jsapi-types";
import {
  locateObject,
  type ObjectConsole,
} from "../../src/actions/object/objects.ts";
import { CommandLifecycle } from "../../src/cli/lifecycle.ts";
import { DhError } from "../../src/errors.ts";
import * as output from "../../src/output.ts";
import {
  type RegisteredPlugin,
  type RegisteredView,
  ViewRegistry,
} from "../../src/plugins/registry.ts";
import {
  type OptionValues,
  type ShownObject,
  ViewRunner,
} from "../../src/plugins/views.ts";

const ENTRY = resolve(import.meta.dir, "../fixtures/plugins/views-plugin.ts");
const PROFILE = {
  name: "local",
  server: "http://localhost:10000",
  kind: "community" as const,
  user: "alice",
};

/** A stand-in for a widget, and the objects it exports. */
function fakeWidget(type: string, exported: unknown[] = []) {
  return {
    type,
    exportedObjects: exported.map((child) => ({
      type: (child as { type: string }).type,
      fetch: async () => child,
    })),
    closed: false,
    close() {
      this.closed = true;
    },
  };
}

let plugin: RegisteredPlugin;
let registry: ViewRegistry;
let lifecycle: CommandLifecycle;

beforeAll(async () => {
  const definition = (await import(ENTRY)).default as Plugin;
  const module = await bundleModule(ENTRY);
  plugin = {
    name: "test-plugin",
    builtin: false,
    views: viewSpecs(definition),
    module: async () => module,
  };
  const builtin: RegisteredPlugin = {
    name: "zz-builtin",
    builtin: true,
    views: [
      {
        name: "zz",
        description: "A built-in view.",
        types: ["test.Box"],
        resolver: false,
        options: [],
        fields: {},
      },
    ],
    module: async () => "",
  };
  registry = new ViewRegistry([plugin, builtin]);
});

afterEach(async () => {
  await lifecycle?.cleanup();
});

function view(name: string): RegisteredView {
  const found = registry.get(name);
  if (!found) throw new Error(`no view ${name}`);
  return found;
}

function runner(): ViewRunner {
  lifecycle = new CommandLifecycle();
  return new ViewRunner(registry, lifecycle, PROFILE);
}

function boxObject(widget = fakeWidget("test.Box")): ShownObject {
  return {
    name: "my_box",
    id: "my_box",
    type: "test.Box",
    value: widget as unknown as dh.Widget,
  };
}

async function show(name: string, options: OptionValues, json: boolean) {
  return await runner().show(view(name), boxObject(), options, json);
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

describe("api-1: json and lines", () => {
  it("calls json with -o json and lines without", async () => {
    expect(await show("box", {}, true)).toEqual({
      json: { name: "a", count: 1 },
    });
    expect(await show("box", {}, false)).toEqual({ lines: ["box test.Box"] });
  });

  it("prints json's fields as key: value lines when a view has no lines", async () => {
    expect(await show("plain", {}, false)).toEqual({
      lines: ["name: test.Box", 'tags: ["x","y"]'],
    });
  });

  it("allows null only for a nullable field", async () => {
    expect(await show("box", { mode: "null-name" }, true)).toEqual({
      json: { name: null, count: 1 },
    });
    const error = await failure(show("box", { mode: "null-count" }, true));
    expect(error.message).toBe("test-plugin: result doesn't match fields");
  });

  for (const mode of ["extra", "wrong-type", "array"]) {
    it(`fails a json result that doesn't match fields: ${mode}`, async () => {
      const error = await failure(show("box", { mode }, true));
      expect(error.code).toBe("plugin_failed");
      expect(error.message).toBe("test-plugin: result doesn't match fields");
    });
  }

  for (const mode of ["not-strings", "not-array"]) {
    it(`fails lines that aren't an array of strings: ${mode}`, async () => {
      const error = await failure(show("box", { mode }, false));
      expect(error.code).toBe("plugin_failed");
      expect(error.message).toBe(
        "test-plugin: lines() didn't return an array of strings",
      );
    });
  }
});

describe("api-2: ctx.fail and errors", () => {
  for (const code of [
    "usage",
    "not_found",
    "conflict",
    "permission_denied",
    "plugin_failed",
  ]) {
    it(`fails with ${code} and its hint`, async () => {
      const error = await failure(
        show("box", { mode: "fail", code, hint: "Try again." }, true),
      );
      expect(error.code).toBe(code as DhError["code"]);
      expect(error.message).toBe("it failed");
      expect(error.hint).toBe("Try again.");
    });
  }

  it("fails even when the plugin catches ctx.fail's error", async () => {
    const error = await failure(show("box", { mode: "fail-caught" }, true));
    expect(error.code).toBe("not_found");
    expect(error.message).toBe("first");
  });

  it("fails with an unknown code as plugin_failed", async () => {
    const error = await failure(
      show("box", { mode: "fail", code: "teapot" }, true),
    );
    expect(error.code).toBe("plugin_failed");
    expect(error.message).toBe("test-plugin: ctx.fail got unknown code teapot");
  });

  it("fails as plugin_failed with a thrown error's message", async () => {
    const error = await failure(show("box", { mode: "throw" }, true));
    expect(error.code).toBe("plugin_failed");
    expect(error.message).toBe("plugin broke");
  });
});

describe("api-6: ctx", () => {
  it("prints progress like dh's own", async () => {
    const note = spyOn(output, "note").mockImplementation(() => {});
    try {
      await show("box", { mode: "progress" }, true);
      expect(note).toHaveBeenCalledWith("working");
    } finally {
      note.mockRestore();
    }
  });

  it("passes the object, view, profile, options and signal", async () => {
    const result = await show("box", { mode: "context", extra: 3 }, true);
    const name = (result.json as { name: string }).name;
    expect(JSON.parse(name)).toEqual({
      object: {
        name: "my_box",
        type: "test.Box",
        id: "my_box",
        value: "test.Box",
      },
      view: "box",
      profile: PROFILE,
      options: { mode: "context", extra: 3 },
      aborted: false,
    });
  });
});

describe("obj-6: childId and viewNames", () => {
  it("builds a child's id", async () => {
    const result = await show("box", { mode: "child", locator: "3" }, true);
    expect(result.json).toEqual({ name: "my_box/box:3", count: 0 });
  });

  for (const locator of ["", "a/b"]) {
    it(`refuses the locator "${locator}"`, async () => {
      const error = await failure(
        show("box", { mode: "child", locator }, true),
      );
      expect(error.code).toBe("plugin_failed");
      expect(error.message).toBe(
        `test-plugin: locator "${locator}" can't be empty or contain /`,
      );
    });
  }

  it("refuses childId in a resolver", async () => {
    const error = await failure(
      runner().resolve(view("box"), boxObject(), "child-id"),
    );
    expect(error.message).toBe("test-plugin: childId is only for views");
  });

  it("lists built-in views first, then the rest by name", async () => {
    const box = await show("box", { mode: "views", type: "test.Box" }, true);
    expect(box.json).toEqual({ name: "zz,box,plain", count: 0 });
    const none = await show("box", { mode: "views", type: "test.None" }, true);
    expect(none.json).toEqual({ name: "", count: 0 });
  });
});

describe("obj-4: resolving ids", () => {
  const leaf = fakeWidget("test.Box");
  const inner = fakeWidget("test.Inner", [leaf]);
  const top = fakeWidget("test.Box", [fakeWidget("test.Other"), inner]);

  function console(): ObjectConsole {
    return {
      connection: {
        getObject: async () => top,
      } as unknown as dh.IdeConnection,
      profile: PROFILE,
      objects: [{ name: "my_box", type: "test.Box" }],
    };
  }

  async function locate(id: string) {
    const run = runner();
    const object = await locateObject(id, console(), registry, run, lifecycle);
    return { run, object };
  }

  it("follows two segments, and the view gets that id and no name", async () => {
    const { run, object } = await locate("my_box/box:1/inner:0");
    expect(object).toMatchObject({
      name: null,
      id: "my_box/box:1/inner:0",
      type: "test.Box",
    });
    const shown = {
      name: object.name,
      id: object.id,
      ...(await object.host()),
    };
    expect(shown.value).toBe(leaf as never);
    const result = await run.show(
      view("box"),
      shown,
      { mode: "context" },
      true,
    );
    const ctx = JSON.parse((result.json as { name: string }).name);
    expect(ctx.object).toEqual({
      name: null,
      type: "test.Box",
      id: "my_box/box:1/inner:0",
      value: "test.Box",
    });
  });

  it("fetches a named object only when it's needed", async () => {
    let fetched = 0;
    const counting = console();
    counting.connection = {
      getObject: async () => {
        fetched++;
        return top;
      },
    } as unknown as dh.IdeConnection;
    const run = runner();
    const object = await locateObject(
      "my_box",
      counting,
      registry,
      run,
      lifecycle,
    );
    expect(fetched).toBe(0);
    await object.host();
    await object.host();
    expect(fetched).toBe(1);
  });

  const errors: [string, string, string, string?][] = [
    ["nope", "not_found", "No object nope", "Run `dh object` to list objects."],
    ["my_box/1", "usage", "Segment `1` isn't `<view>:<locator>`"],
    ["my_box/heatmap:1", "usage", "No dh object view heatmap"],
    [
      "my_box/inner:1",
      "usage",
      "my_box is test.Box, which inner doesn't show",
      "Use `my_box/box:1`.",
    ],
    ["my_box/plain:1", "usage", "The plain view has no resolver"],
    ["my_box/box:9", "not_found", "my_box has no object 9"],
    ["my_box/box:none", "not_found", "my_box has no object none"],
    [
      "my_box/box:number",
      "plugin_failed",
      "test-plugin: resolve() didn't return an object",
    ],
  ];
  for (const [id, code, message, hint] of errors) {
    it(`fails ${id} with ${code}`, async () => {
      const error = await failure(locate(id));
      expect(error.code).toBe(code as DhError["code"]);
      expect(error.message).toBe(message);
      if (hint) expect(error.hint).toBe(hint);
    });
  }
});
