# TypeScript plugins: implementation plan

Working notes on how the implementation is sliced. Nothing here is contract:
behavior and acceptance criteria are in
[TypeScript plugins design](../docs/PLUGINS_TS_DESIGN.md) and the user docs it
links. If this plan and those disagree, they win.

## Stack

| # | Scope | Delivers | PR |
| --- | --- | --- | --- |
| 1 | Sandbox | `sandbox-*` | |
| 2 | Plugin API, objects and the built-in `table` (`--reverse` and `--truncate` only) | `api-*` but `api-3`, `obj-*` | |
| 3 | The built-in `ui` | `ui-*` | |
| 4 | Plugin sources, `dh plugin`, `@deephaven/cli-plugin` published | `src-*`, `api-3` | |
| 5 | `table` options | Its own design, in `OBJECTS_TABLE.md`, using [collection shaping](../docs/COLLECTIONS.md) and its table rendering, with the `ctx` table helpers | |
| 6 | `ui` moves to `deephaven.ui` (deephaven-plugins, then this repo) | `move-*` | |
| — | Command plugins | Its own design | |

Nothing loads code from a server before PR 4. Each PR description lists the
IDs it delivers and the tests that prove them. When a PR merges, link it in
the PR column; PR 6 links one PR in each repo.

## Notes

- **PR 1** proves the sandbox with test plugins run through an internal
  runner; it adds no commands. PR 2 holds the `api-*` criteria because they're
  written against `dh object <view>`.
- **Built-in first:** PRs 2 and 3 load only built-in plugins. Criteria that
  need other plugins, such as `api-1`'s bad results or `obj-4`'s resolvers,
  are proven with unit tests that run views from plugin definitions in the
  test; end-to-end tests use the built-ins. `api-3` checks package files, so
  it waits for PR 4's sources. PR 3 adds end-to-end resolver tests with `ui`.
- **PR 2's `table`** renders in the plugin itself, with
  [collection shaping](../docs/COLLECTIONS.md)'s defaults and output, so PR 5 adds options without changing that output.
  PR 5 moves the rendering into `dh` behind the `ctx` table helpers, shared
  with `dh pq`'s CSV renderer; that brings `FORCE_COLOR` column colors and
  truncation by display width, where PR 2 counts characters.
- **PR 2's built-ins:** `packages/cli-plugin/` starts here as a Bun
  workspace package, unpublished: `definePlugin`, the plugin types, the spec
  checks and `buildPlugin(entry)`; the `deephaven-cli-plugin` command around
  it comes in PR 4. `bun run build` builds each built-in and bakes in its spec
  and module with `--define DH_BUILD_PLUGINS`. From source, `dh` imports each
  built-in's definition for its spec, and bundles its module only when a view
  runs, so help and `dh agents` stay fast.
- **PR 2's console and objects:** `dh object` targets a console like
  `dh exec` but never creates one. It lists variables with
  `IdeConnection.subscribeToFieldUpdates` and fetches with
  `IdeConnection.getObject`; no script session is started.
- **PR 2's `table` reads** the first and last 10 rows with two `setViewport`
  calls (a plugin can't build the `RangeSet` that `createSnapshot` takes).

- **Engine:** `quickjs-emscripten-core` with
  `@jitl/quickjs-wasmfile-release-sync` (no asyncify), pinned. Embed the
  `.wasm` with `import … with { type: "file" }` and read it from Bun's virtual
  file system. Limits via `setMemoryLimit`, `setMaxStackSize` and an interrupt
  handler checking `timeoutMs()`.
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
- **PR 6:** build the built-in `ui` module unchanged in deephaven-plugins
  `plugins/ui/src/js` into `dist/cli/` after the web build; then remove
  `src/plugins/builtin/ui/` here. Its adapters stay.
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
  `package.json`; ask Core to. Until then authors use `DH_CLI_PLUGIN_PACKAGES`.
