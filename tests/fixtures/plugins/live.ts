// Runs plugins in the sandbox against a real Community server, with dh's
// runtime flags; tests/plugins/live.test.ts checks what it prints.
// Usage: live.ts <origin> <psk> <cacheDir>
import { writeSync } from "node:fs";
import type { dh } from "@deephaven/jsapi-types";
import {
  connectCommunity,
  disconnect,
  loginCommunity,
} from "../../../src/actions/auth/community.ts";
import {
  TableAdapter,
  ViewportDataAdapter,
} from "../../../src/plugins/adapters/table.ts";
import { WidgetAdapter } from "../../../src/plugins/adapters/widget.ts";
import { PluginSandbox } from "../../../src/plugins/sandbox.ts";

const [origin = "", psk = "", cacheDir = ""] = process.argv.slice(2);

const SCRIPT = `
from deephaven import empty_table, time_table, ui
ticking = time_table("PT0.2S").update("V = i")
wide = empty_table(1000).update([f"C{c} = i * {c}" for c in range(10)])
small = empty_table(3).update("X = i")
cells = empty_table(1).update([
    "L = 12345678901234L",
    "D = '2024-01-02T03:04:05Z'",
    "B = java.math.BigDecimal.valueOf(1.25)",
    "N = java.math.BigInteger.valueOf(7)",
    "I = (int)3",
    "S = \`x\`",
])

@ui.component
def panel():
    return ui.flex(ui.text("hello"), ui.table(small))

el = panel()
`;

const PLUGIN = `
export default {
  async ticking(table) {
    const names = table.columns.map((c) => c.name);
    table.setViewport(0, 9);
    const seen = await new Promise((resolve) => {
      const counts = [];
      const remove = table.addEventListener("updated", (e) => {
        counts.push(e.detail.rows.length > 0);
        if (counts.length === 3) {
          remove();
          resolve(counts);
        }
      });
    });
    return { names, seen };
  },

  async cells(table) {
    table.setViewport(0, 0);
    const row = (await table.getViewportData()).rows[0];
    return Object.fromEntries(
      table.columns.map((c) => {
        const v = row.get(c);
        return [c.name, typeof v === "object" ? [v.asNumber(), v.toString()] : v];
      }),
    );
  },

  read(table, data) {
    const columns = table.columns;
    let sum = 0;
    for (const row of data.rows) for (const c of columns) sum += row.get(c);
    return sum;
  },

  async widget(widget) {
    // deephaven.ui answers setState, then sends the document.
    const document = new Promise((resolve) => {
      const remove = widget.addEventListener("message", (e) => {
        const { method } = JSON.parse(e.detail.getDataAsString());
        if (!method?.startsWith("document")) return;
        remove();
        resolve([e.type, method, e.detail.exportedObjects.map((o) => o.type)]);
      });
    });
    widget.sendMessage(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "setState", params: [{}] }));
    const [type, method, exported] = await document;
    return { widgetType: widget.type, type, method, exported };
  },
};
`;

const conn = await connectCommunity(origin, cacheDir, 30_000);
await loginCommunity(conn, { method: "psk", secret: psk }, 30_000, "auth_failed");
const ide = await conn.client.getAsIdeConnection();
const session = await ide.startSession("python");
await session.runCode(SCRIPT);

async function sandbox(): Promise<PluginSandbox> {
  const s = await PluginSandbox.create({
    packageName: "live-test",
    signal: new AbortController().signal,
  });
  await s.load(PLUGIN, "plugin.js");
  return s;
}

const results: Record<string, unknown> = {};

// sandbox-2
const ticking = await session.getTable("ticking");
const s1 = await sandbox();
results.ticking = await s1.call(["ticking"], [
  new TableAdapter(s1.scope, ticking),
]);
s1.dispose();
ticking.close();

// sandbox-12
const widget = (await session.getObject({
  type: "deephaven.ui.Element",
  name: "el",
})) as dh.Widget;
const s2 = await sandbox();
results.widget = await s2.call(["widget"], [
  new WidgetAdapter(s2.scope, widget),
]);
s2.dispose();
widget.close();

// sandbox-13
const cells = await session.getTable("cells");
const s4 = await sandbox();
results.cells = await s4.call(["cells"], [new TableAdapter(s4.scope, cells)]);
s4.dispose();
cells.close();

// sandbox-9 (manual): the same cell reads outside and inside the sandbox.
const wide = await session.getTable("wide");
wide.setViewport(0, 999);
const data = await wide.getViewportData();
const columns = wide.columns;
let start = performance.now();
let nativeSum = 0;
for (const row of data.rows) for (const c of columns) nativeSum += row.get(c);
const nativeMs = performance.now() - start;
const s3 = await sandbox();
start = performance.now();
const sandboxSum = await s3.call(["read"], [
  new TableAdapter(s3.scope, wide),
  new ViewportDataAdapter(s3.scope, data),
]);
const sandboxMs = performance.now() - start;
s3.dispose();
wide.close();
results.reads = { same: nativeSum === sandboxSum, nativeMs, sandboxMs };

// The JS API silences console once loaded.
writeSync(1, `${JSON.stringify(results)}\n`);
disconnect(conn.client);
process.exit(0);
