# TypeScript plugins: implementation plan

Working notes on how the implementation is sliced. Nothing here is contract:
behavior and acceptance criteria are in
[TypeScript plugins design](../docs/PLUGINS_TS_DESIGN.md) and the user docs it
links. If this plan and those disagree, they win.

## Stack

| # | PR | Delivers |
| --- | --- | --- |
| 1 | Sandbox and plugin API | `sandbox-*`, `api-*`, `bun run acceptance` |
| 2 | Objects and the built-in `table` (`--reverse` only) | `obj-*` |
| 3 | The built-in `ui` | `ui-*` |
| 4 | Plugin sources, `dh plugin`, `@deephaven/cli-plugin` published | `src-*` |
| 5 | `ui` moves to `deephaven.ui` (deephaven-plugins, then this repo) | `move-*` |
| — | `table` options | Its own design in `OBJECTS_TABLE.md`; any time after PR 2 |
| — | Command plugins | Its own design |

Nothing loads code from a server before PR 4. Each PR description lists the
IDs it delivers and pastes `bun run acceptance plugins-ts` output for them.

## Notes

- **Engine:** `quickjs-emscripten-core` with
  `@jitl/quickjs-wasmfile-release-sync` (no asyncify), pinned. Embed the
  `.wasm` with `import … with { type: "file" }` and read it from Bun's virtual
  file system. Limits via `setMemoryLimit`, `setMaxStackSize` and an interrupt
  handler checking `timeoutMs()`.
- **`bun run acceptance <design>`:** reads the design doc's criteria
  (`**<id>** \`<how>\``), greps test names for `<id>:`, prints
  `<id>  <how>  <test files or "—">`, exits 1 for an uncovered non-`manual`
  ID. Generic over design docs, so later designs reuse it.
- **Built-ins:** `src/plugins/builtin/<name>/`, built with the same build
  command authors use, embedded by `bun run build`.
- **`@deephaven/cli-plugin`:** `packages/cli-plugin/`, unpublished until
  PR 4. The build imports the entry once to validate, then bundles with
  esbuild (`format: "esm"`, `platform: "neutral"`). Versioned on its own
  semver, apart from `dh`, and published only when it changes; an
  `apiVersion` bump is a major release. Its `apiVersion` constant and `dh`'s
  supported versions come from one shared source file. Changelog entries
  that need a newer `dh` name the first version that has it.
- **Cache:** `<config dir>/plugins/ts/`: `packages/<encoded name>@<version>/`
  (files plus a `used` timestamp), `sources/<encoded base>.json`, and
  `consoles.json` (console → worker base, for `--help`). `dh plugin sync`
  drops packages unused for 30 days.
- **`ui` opening:** send `setState` with empty state; wait for the first
  `documentPatched` (or legacy `documentUpdated`); `documentError` is
  `plugin_failed` with the server's message. Locators count the widget's
  initial `exportedObjects`, then each message's, in arrival order.
- **PR 5:** build the built-in `ui` module unchanged in deephaven-plugins
  `plugins/ui/src/js` into `dist/cli/` after the web build; then remove
  `src/plugins/builtin/ui/` here. Its allowlist entries stay.
- **`table` options candidates** (for its own design): rows (filter, sort,
  limit or viewport, distinct); columns (select, column limit, types,
  custom columns); schema only; formatting and time zone (default the
  user's); totals and column statistics; download; adding rows. Tables can be
  long and wide (thousands of columns), so defaults must limit both.
- **`cliVersion` from source:** `dh` run from source (or built locally)
  reports `package.json`'s version, currently `3.0.0`, so a plugin needing
  `>=3.2.0` shows as `unsupported`. Candidates: skip the check on the `dev`
  channel, or keep `package.json` at the next release's version.
- **Core follow-up:** Core's development registration doesn't serve
  `package.json`; ask Core to. Until then authors use `DH_PLUGIN_PACKAGES`.
