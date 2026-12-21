// A test plugin for tests/plugins/views.test.ts, built like the built-ins.
// `ctx.options.mode` picks what each view does.
import { definePlugin, type ObjectContext } from "@deephaven/cli-plugin";

interface Box {
  type: string;
  exportedObjects: unknown[];
}

const box = (ctx: ObjectContext) => ctx.object.value as Box;

async function json(ctx: ObjectContext): Promise<object> {
  switch (ctx.options.mode) {
    case "extra":
      return { name: "a", count: 1, extra: true };
    case "wrong-type":
      return { name: "a", count: "1" };
    case "null-name":
      return { name: null, count: 1 };
    case "null-count":
      return { name: "a", count: null };
    case "array":
      return [1];
    case "context":
      return {
        name: JSON.stringify({
          object: { ...ctx.object, value: box(ctx).type },
          view: ctx.view,
          profile: ctx.profile,
          options: ctx.options,
          aborted: ctx.signal.aborted,
        }),
        count: 0,
      };
    case "child":
      return { name: ctx.childId(String(ctx.options.locator)), count: 0 };
    case "views":
      return { name: ctx.viewNames(String(ctx.options.type)).join(","), count: 0 };
    case "progress":
      ctx.progress("working");
      return { name: "a", count: 1 };
    case "fail":
      ctx.fail(ctx.options.code as "usage", "it failed", ctx.options.hint as string);
      return { name: "unreachable", count: 0 };
    case "fail-caught":
      try {
        ctx.fail("not_found", "first");
      } catch {
        // ctx.fail still fails the command.
      }
      return { name: "a", count: 1 };
    case "throw":
      throw new Error("plugin broke");
    default:
      return { name: "a", count: 1 };
  }
}

export default definePlugin({
  cliVersion: "*",
  views: {
    box: {
      description: "Show a test box.",
      types: ["test.Box"],
      fields: {
        name: { type: "string", description: "A name.", nullable: true },
        count: { type: "number", description: "A count." },
      },
      json,
      async lines(ctx) {
        if (ctx.options.mode === "not-strings") return ["a", 1] as string[];
        if (ctx.options.mode === "not-array") return "a" as unknown as string[];
        return [`box ${box(ctx).type}`];
      },
      async resolve(ctx, locator) {
        if (locator === "child-id") ctx.childId("x");
        if (locator === "none") return null;
        if (locator === "number") return 1;
        return box(ctx).exportedObjects[Number(locator)] ?? null;
      },
    },
    plain: {
      description: "Show a test box without lines.",
      types: ["test.Box", "test.Inner"],
      fields: {
        name: { type: "string", description: "A name." },
        tags: { type: "array", description: "Tags." },
      },
      async json(ctx) {
        return { name: box(ctx).type, tags: ["x", "y"] };
      },
    },
    inner: {
      description: "Show a test inner object.",
      types: ["test.Inner"],
      fields: { name: { type: "string", description: "A name." } },
      async json(ctx) {
        return { name: ctx.object.id };
      },
      async resolve(ctx, locator) {
        return box(ctx).exportedObjects[Number(locator)] ?? null;
      },
    },
  },
});
