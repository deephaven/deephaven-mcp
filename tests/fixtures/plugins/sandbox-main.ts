// Compiled into a standalone binary by tests/plugins/compiled.test.ts, to prove
// the sandbox runs with nothing beside the executable.
import { PluginSandbox } from "../../../src/plugins/sandbox.ts";

const sandbox = await PluginSandbox.create({
  packageName: "compiled-test",
  signal: new AbortController().signal,
});
await sandbox.load(
  "export default { async run(ctx) { return { sum: ctx.a + ctx.b, global: typeof Bun }; } };",
  "plugin.js",
);
console.log(JSON.stringify(await sandbox.call(["run"], [{ a: 2, b: 3 }])));
sandbox.dispose();
