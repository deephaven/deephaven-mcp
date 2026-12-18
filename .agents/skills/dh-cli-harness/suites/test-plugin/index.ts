import { definePlugin } from "@deephaven/cli-plugin";

/**
 * A fixture plugin for the harness: its one view fails on demand, so the
 * suite covers the error codes only a plugin reports.
 */
export default definePlugin({
  cliVersion: ">=3.0.0",
  views: {
    "test-fail": {
      description: "Fail with the error code given (test fixture).",
      types: ["Table"],
      fields: { ok: { type: "boolean", description: "Never returned." } },
      options: {
        code: {
          type: "string",
          description: "What to fail with; throw raises a plain error.",
          choices: ["conflict", "permission_denied", "plugin_failed", "throw"],
          required: true,
        },
      },
      async json(ctx) {
        const code = ctx.options.code;
        if (code === "throw") throw new Error("test-fail: thrown on request");
        if (
          code === "conflict" ||
          code === "permission_denied" ||
          code === "plugin_failed"
        ) {
          ctx.fail(
            code,
            `test-fail: ${code} on request`,
            "This is a test fixture.",
          );
        }
        return { ok: true };
      },
    },
  },
});
