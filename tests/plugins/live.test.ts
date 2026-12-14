import { expect, test } from "bun:test";
import { resolve } from "node:path";
import { RUNTIME_FLAGS } from "../../scripts/build.ts";
import { run, tempDir } from "../helpers.ts";

// Against a real Community server with deephaven.ui and a PSK, e.g.
//   docker run --rm -p 10123:10000 -e START_OPTS="-Dauthentication.psk=<psk>" ghcr.io/deephaven/server
// DH_TEST_DHC_PSK_URL=localhost:10123 DH_TEST_DHC_PSK=<psk> bun test tests/plugins/live.test.ts
const PSK_URL = process.env.DH_TEST_DHC_PSK_URL ?? "";
const PSK = process.env.DH_TEST_DHC_PSK ?? "";
const LIVE = resolve(import.meta.dir, "../fixtures/plugins/live.ts");

test.skipIf(!PSK_URL || !PSK)(
  "sandbox-2, sandbox-12, sandbox-13: plugins use a real table and widget through proxies",
  async () => {
    const out = await run([
      process.execPath,
      ...RUNTIME_FLAGS,
      LIVE,
      `http://${PSK_URL}`,
      PSK,
      await tempDir("dh-live-"),
    ]);
    expect(out.code, out.stderr).toBe(0);
    const results = JSON.parse(out.stdout);

    // sandbox-2: columns, then three `updated` events, then stopped.
    expect(results.ticking.names).toEqual(["Timestamp", "V"]);
    expect(results.ticking.seen).toHaveLength(3);

    // sandbox-12: the message event and its detail, as proxies.
    expect(results.widget).toEqual({
      widgetType: "deephaven.ui.Element",
      type: "message",
      method: "documentPatched",
      exported: ["Table"],
    });

    // sandbox-13: wrapper cells as proxies, others as primitives.
    expect(results.cells).toEqual({
      L: [12345678901234, "12345678901234"],
      D: [1704164645000000000, "1704164645000000000"],
      B: [1.25, "1.25"],
      N: [7, "7"],
      I: 3,
      S: "x",
    });

    // sandbox-9 is manual: this prints the timing for the PR's transcript.
    expect(results.reads.same).toBe(true);
    console.error(
      `sandbox-9: 10,000 cell reads: ${results.reads.nativeMs.toFixed(1)} ms outside the sandbox, ${results.reads.sandboxMs.toFixed(1)} ms inside`,
    );
  },
  { timeout: 60_000 },
);
