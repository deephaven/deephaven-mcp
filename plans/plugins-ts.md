# TypeScript plugins

Add `dh object` and the TypeScript plugins behind it: object plugins (views,
each optionally with a resolver) and command plugins, built into `dh` or
bundled in Deephaven web plugins, all run in a sandbox that reaches the server
only through an allowlisted part of the JS API.

The surface is in [Objects](../docs/OBJECTS.md),
[`deephaven.ui` objects](../docs/OBJECTS_UI.md), [Tables](../docs/OBJECTS_TABLE.md)
and [TypeScript plugins](../docs/PLUGINS_TS.md); the design is in
[TypeScript plugins architecture](../docs/PLUGINS_TS_ARCHITECTURE.md); writing
a plugin is in [Writing a TypeScript plugin](../docs/PLUGINS_TS_AUTHORING.md).
Those docs describe the finished behavior: each PR must match them, or change
them in the same PR and say so.

Names, formats, paths and output below are exact; internal function and module
names are up to the implementer, matching existing patterns. Nothing has
shipped, so nothing migrates.

## Stack

| # | PR | Repo | Section |
| --- | --- | --- | --- |
| — | Design: CLI surface | This | The four surface docs (PR #220) |
| — | Design: architecture, authoring guide, this plan | This | — |
| 1 | Sandbox and plugin API | This | [1](#1-sandbox-and-plugin-api) |
| 2 | Objects and the built-in `table` | This | [2](#2-objects-and-the-built-in-table) |
| 3 | The built-in `ui` | This | [3](#3-the-built-in-ui) |
| 4 | Plugin sources | This | [4](#4-plugin-sources) |
| 5 | `ui` moves to `deephaven.ui` | deephaven-plugins, then this | [5](#5-ui-moves-to-deephavenui) |
| 6 | Command plugins | This | [6](#6-command-plugins) |
| — | Follow-up | deephaven-core | Serve `package.json` under development registration |

Nothing loads code from a server before PR 4, and the sandbox is in place from
PR 1. The allowlist grows in the PR that first needs each class.

## 1. Sandbox and plugin API

**Engine**

- `quickjs-emscripten-core` with `@jitl/quickjs-wasmfile-release-sync` (no
  asyncify), versions pinned. The `.wasm` is embedded in the compiled binary
  (`import … with { type: "file" }`) and read from Bun's virtual file system.
- One runtime per plugin per command. Memory limit 256 MiB
  (`setMemoryLimit`), stack 1 MiB (`setMaxStackSize`). An interrupt handler
  stops any synchronous stretch of plugin code longer than `timeoutMs()`
  (`DH_TIMEOUT`, default 30 s): `plugin_failed`,
  `<package>: plugin code ran for more than <n> s without yielding`. Ctrl-C
  sets `ctx.signal.aborted`, interrupts running plugin code, and ends as
  `cancelled`, as for built-in commands.
- No module loader: the module is evaluated as an ES module, and any `import`
  in it, static or dynamic, fails.
- **Teardown,** when the command ends, for each runtime in reverse order of
  creation: remove every listener it registered, release every stand-in,
  dispose the runtime, then disconnect what `ctx` opened. A listener call
  arriving after teardown is dropped.

**The allowlist** (`src/plugins/allowlist.json`):

```json
{
  "classes": {
    "core:Table": ["columns", "size", "setViewport", "addEventListener", "close"],
    "enterprise:Client": ["getDbServers"]
  }
}
```

- A key is `<api>:<path>`: `api` is `core` (the Core JS API module) or
  `enterprise` (the Enterprise one), and `path` the class's dotted path in
  that module (`i18n.DateTimeFormat`). The value lists the members a plugin
  may read, write or call; static members are listed as `static <name>`.
- PR 1 ships it with `"classes": {}`. Tests use their own allowlist.
- **Never listed,** checked by a test: `login`, `relogin`, `createAuthToken`,
  `challengeResponse`, `getChallengeNonce`, `getRefreshToken`, `shareObject`
  and `getSharedObject`, on any class.
- **Drift test:** every listed class and member exists in
  `@deephaven/jsapi-types` or `@deephaven-enterprise/jsapi-types` at the
  versions in `package.json`; a missing one fails with
  `allowlist: <key>.<member> isn't in the JS API types`.

**The boundary**

- A value crossing into plugin code, by what it is at run time:

| Value | Plugin gets |
| --- | --- |
| `string`, `number`, `boolean`, `null`, `undefined`, `bigint` | The value |
| An array, or a plain object (prototype `Object.prototype` or `null`) | A copy, recursively |
| A typed array | A copy, as an array of numbers |
| An instance of an allowlisted class, by `instanceof` against the classes the API module exports, most specific first | A stand-in |
| A promise | A plugin-side promise of the value it resolves to, crossing the same way |
| Anything else | Refused: the access throws `<Class>.<member> returned a value plugins can't use` |

- A stand-in's member access, by name, against its class's list; anything else
  throws a `TypeError` in the plugin with exactly
  `<Class>.<member> is not available to plugins`, where `<Class>` is the key's
  path (`Table`, `i18n.DateTimeFormat`). `constructor`, `__proto__` and
  `prototype` are never available. Methods are called with `this` bound to the
  real object.
- A value from the plugin (argument or property write): plain data and
  stand-ins cross back as themselves and their real objects; a function
  becomes a callback that calls into the runtime, its arguments crossing as
  above. Anything else: `TypeError: <Class>.<member> was given a value it
  can't use`.
- JS API exceptions are rethrown in the plugin as `Error` with the same
  message.
- More than 100,000 stand-ins held at once in a runtime: `plugin_failed`,
  `<package>: plugin holds more than 100000 JS API objects`.

**`ctx`**, for every call:

```ts
interface InvocationContext {
  args: Record<string, string | string[] | undefined>;
  options: Record<string, string | number | boolean | string[] | number[] | undefined>;
  profile: { name: string; server: string; kind: "enterprise" | "community"; user: string };
  json: boolean;
  signal: { readonly aborted: boolean };
  progress(message: string): void;
  fail(code: "usage" | "not_found" | "conflict" | "permission_denied" | "plugin_failed",
       message: string, hint?: string): never;
}
```

PR 2 adds what object plugins get, and PR 6 what commands get.

**Plugin API** (`packages/cli-plugin/`, unpublished until PR 4):
`definePlugin`, the `ObjectView` and command types, and the `ctx` types,
which re-export from `@deephaven/jsapi-types`,
`@deephaven-enterprise/jsapi-types` and `@deephaven-enterprise/client-utils`
only. `definePlugin` returns its argument, marked so `dh` can tell a plugin
from any other default export.

**Built-in plugins:** each is a module and a spec under
`src/plugins/builtin/<name>/`, built by `bun run build` with the same build
command plugin authors use (section 4) and embedded in the binary. They load
through the same loader, sandbox and allowlist as any other plugin; their
source is `built-in`.

**Rendering:** `rows` (array of objects: a table for people), `object` (one
object: `key: value` lines), `text` (a string, printed as is; `-o json` gives
`{"text": …}`) and `none`, with `human(result, ctx)` replacing the people's
rendering. A result that isn't plain data, or doesn't match the declared kind:
`plugin_failed`, `<package>: result isn't <kind>`.

**Error codes** added to `ERROR_CODES` (and so to `dh agents`):

| Code | Exit | `dh agents` description |
| --- | --- | --- |
| `plugin_failed` | 6 | A plugin's code failed |
| `plugin_invalid` | 2 | A plugin's files are malformed or inconsistent |
| `plugin_unavailable` | 2 | A plugin's files are missing; run dh plugin sync |
| `not_found` | 2 | Something the command named doesn't exist |
| `conflict` | 2 | The request conflicts with the current state |
| `permission_denied` | 4 | Not allowed for this user |

- `plugin_failed`: plugin code threw anything but `ctx.fail`, a limit was hit,
  or `ctx.fail("plugin_failed", …)`. The message is the error's; its stack
  only with `DH_DEBUG`.
- `plugin_invalid`: the module's digest doesn't match the spec
  (`<package>: module doesn't match its digest`); its default export didn't
  come from `definePlugin` (`<package>: module's default export isn't a
  plugin`); or it lacks the invoked view, resolver or leaf
  (`<package>: module has no <view or command path>`).

## 2. Objects and the built-in `table`

**`ctx`** for object views and resolvers adds:

```ts
interface ObjectContext extends InvocationContext {
  object: { name: string | null; type: string; id: string; value: unknown };
  view: string;
  childId(locator: string): string; // views only
  viewNames(type: string): string[];
}
```

- `object.value` is the object as the JS API fetches it (`dh.Table`,
  `dh.Widget`, …), as a stand-in. `name` is the console name for a named
  object, `null` for a resolved one; `id` is the object id it was reached by.
- `childId(locator)`: `<object.id>/<view>:<locator>`. An empty locator or one
  containing `/`: `plugin_failed`, `<package>: locator "<locator>" can't be
  empty or contain /`. Called in a resolver: `plugin_failed`,
  `<package>: childId is only for views`.
- `viewNames(type)`: the registered views for `type`, built-ins first, then
  by name; `[]` if none.

**Commands:** `dh object`, `dh object <view> <object-id>` and
`dh object detail <object-id>`, each taking `--console` (chosen as for
`dh exec`) and `-o json`; `dh console object` is the same command.

**Listing** (`dh object`): one line per console object, in the server's order,
`<name>:<views>`, `<views>` joined by `,`, or the type when there are none.
`-o json`: an array of `{ "name", "type", "views": [...] }`.

**Object ids:** `<name>[/<segment>]...`, split on `/`; each segment splits at
its first `:` into `<view>` and `<locator>`. Resolution, in order, stopping at
the first error:

| Step | Error |
| --- | --- |
| Find the console object `<name>` | `not_found`: `No object <name>`, hint ``Run `dh object` to see what's there.`` |
| A segment with no `:`, or empty either side | `usage`: ``Segment `<segment>` isn't `<view>:<locator>` `` |
| `<view>` isn't registered | `usage`: `No dh object view <view>`, hint ``Run `dh object` to see what each object uses.`` |
| `<view>` doesn't show the current object's type | `usage`: `<id so far> is <type>, which <view> doesn't show`; hint ``Use `<id so far>/<other>:<locator>`.`` when exactly one view of that type has a resolver |
| `<view>` has no resolver | `usage`: `The <view> view has no resolver` |
| The resolver fails | Its error, such as `not_found` from `ctx.fail` |

The resolver's result is fetched, if it's a `dh.WidgetExportedObject`, into
the next object; its type is the exported object's `type`.

**Running a view** on the resolved object: unknown view is `usage`,
`No dh object subcommand <view>`, hint
``Run `dh object` to see what each object uses.``; a view that doesn't show
the type is `usage`, `<id> is <type>`, hint ``Use `dh object <v> <id>`.``
when the type has exactly one view `<v>`, else
``Use `dh object detail <id>`.``

**`dh object detail <object-id>`** takes the view's options too, when the type
has exactly one view:

- Human output: `type: <type>`, then:

| The type has | Then |
| --- | --- |
| No view | Nothing |
| One view, with a required option | A blank line and ``Needs options: `dh object <view> --help` ``. The view isn't run |
| One view, with other options | A blank line, the view's human output, a blank line and ``More options: `dh object <view> --help` `` |
| One view, no options | A blank line and the view's human output |
| Several views | A blank line and ``Views: `dh object <v> <id>`, …``, in `viewNames` order, with `` `dh object <v> --help` `` for a view with a required option. None is run |

- `-o json`: `{ "type", "views": [...], "output": <the view's -o json> | null }`.
- If the view fails, `detail` fails with the same error and exit code, and
  prints nothing on stdout.

**Registration before parsing:** when `argv` is `dh object` (or
`dh console object`) with anything but `--help`, `dh` resolves the target
console and registers the built-ins. (PR 4 adds the console's worker.)

**The `table` built-in:** view `table` for type `Table`, no resolver. Its
options are [Tables](../docs/OBJECTS_TABLE.md)'s; that design must be
complete before this PR. The allowlist gains the `core:` classes it uses.

## 3. The built-in `ui`

`src/plugins/builtin/ui/`: views `ui` (type `deephaven.ui.Element`) and
`ui-dashboard` (type `deephaven.ui.Dashboard`), sharing their code; both with
a resolver, no options, output `object` with field `tree`, and `human`
printing the tree. The allowlist gains `core:Widget` and
`core:WidgetExportedObject` (and `size` and `columns` on `core:Table`).

- **Opening:** sends `setState` with empty state, as the web client does on
  open, and waits for the first `documentPatched` (or legacy
  `documentUpdated`). `documentError` instead is `plugin_failed` with the
  server's message, and nothing on stdout. Any other method is
  `plugin_failed`, ``deephaven.ui sent an unknown message `<method>` ``.
- **Locators:** one counter from `0`, starting with the widget's initial
  `exportedObjects` and continuing through each message's, in arrival order,
  as `deephaven.ui`'s web client counts; it matches `__dhObid`.
- **Tree lines,** two spaces per level:

| Node | Line |
| --- | --- |
| `deephaven.ui.components.<X>` | `[<x>]`, `<X>` lowercased |
| `deephaven.ui.html.<tag>` | `[html.<tag>]` |
| `deephaven.ui.icons.<name>` | `[icon.<name>]` |
| `deephaven.ui.elements.UITable` | The table it shows, as an object (below) |
| An exported object | `[<views>:<locator>]`, `<views>` from `ctx.viewNames` joined by `,`, else its type; for a table, then ` <rows> rows, <columns> columns` |
| A plain text child | The text, quoted |
| Any other element | `[<element-name>]`, the full name, with its children |

  After the bracket: the node's label, quoted, from its `title` prop, else its
  `label` prop, else its text children joined; `[active]` on the child of a
  `stack` at its `active_item_index` (the first when unset);
  `selected="<key>"` from `selected_key`, else `default_selected_key`; and
  `(<n> options)` for a picker's items. Quoted text longer than 120
  characters is cut to 119 and `…`.
- **Hint:** only when there are objects, after a blank line,
  ``Open one: `dh object detail <ctx.childId("<locator>")>` ``.
- **JSON:** `{ "tree": <node> }`. An element is `{ "element": "<full name>",
  "label"?, "active"?: true, "selected"?, "options"?: <n>, "children"?: [...] }`,
  an object is `{ "type", "id", "views": [...], "rows"?, "columns"? }`, and
  text is a string.
- **`resolve(ctx, locator)`:** opens, then returns exported object
  `<locator>`, or `ctx.fail("not_found", "<ctx.object.id> has no object <locator>")`.

## 4. Plugin sources

**Declaration:** `package.json` `deephaven.cli.spec`, a string path relative
to the package. Normalized, it must stay inside the package.

**Spec** (`plugin.json`), written by `deephaven-cli-plugin build`:

| Field | Value |
| --- | --- |
| `schema` | `1`. Another value: `unsupported`, `Spec version <n>; this dh reads 1.` |
| `api` | Plugin API major version; `dh` supports `[1]`. Otherwise `unsupported`, `Plugin API <n>; this dh supports 1.` |
| `dh` | semver range of `dh` versions; outside it `unsupported`, `Needs dh <range>; this is <version>.` |
| `name`, `version` | The package's; must equal the manifest entry's |
| `module` | Path of the module relative to `plugin.json`'s directory, staying inside the package |
| `digest` | `sha256:<hex>` of the module's bytes |
| `views` | Array of `{ name, description, help?, types: string[], resolver: boolean, options, output }` |
| `commands` | Array of command nodes: `{ name, description, help?, requires?, console?, args?, options?, output?, commands? }`. A node has `commands` (a group) or `output` (a leaf), not both. `requires` (`enterprise`, `community`, `any`; default `any`) applies to the node and its children |

- **Args:** `{ name, description, optional: boolean, variadic: boolean }`, in
  order; only the last may be variadic, and required ones come first.
- **Options:** `{ key, flags, type, description, multiple?, choices?,
  required?, default? }`, with `type` `string`, `number` or `boolean`. `flags`
  is derived from the camelCase `key`: `--<kebab> <value>` (string, number),
  `--<kebab> <value...>` (with `multiple`), `--<kebab>` (boolean defaulting to
  `false`), `--no-<kebab>` (boolean defaulting to `true`). A number option's
  value that isn't a number is `usage`: `--<kebab> must be a number`.
- **Output:** `{ kind, fields? }`; `kind` is `rows`, `object`, `text` or
  `none`; `fields` (required for `rows` and `object`, absent otherwise) maps a
  name to `{ type, description, nullable? }`, `type` one of `string`, `number`,
  `boolean`, `object`, `array`.
- Unknown fields are ignored.

**Sources and fetching** exactly as in the architecture doc's
[Sources](../docs/PLUGINS_TS_ARCHITECTURE.md#sources). Every request has a
`timeoutMs()` timeout and no credentials. A `404` on `manifest.json` is "no
plugins", not an error; other failures keep the source's previous cache and
are reported by `dh plugin sync`. This PR fetches object plugins from the
console's worker; command sources come in PR 6.

**Cache** (`<config dir>/plugins/ts/`):

| Path | Content |
| --- | --- |
| `packages/<encodeURIComponent(name)>@<version>/` | `package.json`, the spec and the module at their package-relative paths, and `used`: the ISO time a source last listed it or it last ran |
| `sources/<encodeURIComponent(base)>.json` | `{ "fetchedAt": "<ISO>", "packages": [{ "name", "version", "cli": true \| false }] }` |
| `consoles.json` | `{ "<profile id>/<console shortcode>": "<worker base URL>" }`; on Community the key is `<profile id>/shared` |
| `checked` | ISO time of the last background check |

`dh plugin sync` removes package directories whose `used` is more than 30
days old.

**Registration before parsing** (extends section 2): with anything but
`--help`, `dh` also fetches the console's worker source (manifest, then new
or changed packages), records it in `consoles.json`, and registers its views.
With `--help`, worker views come from `consoles.json`'s cache, fetched only if
that console has none.

**Conflicts:** view names and nouns match `^[a-z][a-z0-9-]*$` and aren't
built-in commands. A view name or noun defined by two packages: a built-in
keeps it; between two others, neither. Either way every non-built-in package
involved is disabled whole, state `conflict`, detail
`Defines <view|command> <name>, which <the built-in <p> plugin|<package>> also defines.`

**`DH_PLUGIN_PACKAGES`:** package directories separated by `path.delimiter`.
Each is read in place (`package.json`, spec, module) on every run, never
cached, and replaces any same-named package from every source in both roles.
Its source is `local`.

**`dh plugin`** (bare noun; no `list` subcommand), as
[TypeScript plugins](../docs/PLUGINS_TS.md#managing-plugins) shows:

- One line per type a package's views show, per command, or per unusable
  package. Columns, each padded to its longest value in the listing plus two
  spaces: `<name>[@<version>]` (built-ins have no version); source (`built-in`,
  `local`, `server` or `console`); then `type: <type>`, `view: <view>` and,
  for a view with a resolver, `locator: yes`; or `command: <noun>`; or the
  state.
- An unusable package's line is followed by its detail, indented four spaces.
- Order: built-ins, `local`, `server`, `console`; by name within each.
- `-o json`: one line, an array of
  `{ "name", "version", "source", "url", "types": [{ "type", "view", "locator" }], "commands": [...], "state", "detail" }`,
  `version` and `url` `null` for built-ins, `state` `ok`, `unsupported` or
  `conflict`, `detail` `null` when `ok`.
- Only packages with a CLI side are listed.

**`dh plugin sync`:** refreshes the command sources (PR 6) and, if there's a
current console, its worker. One line per source,
`<base>: <n> CLI plugins (<a> added, <c> changed, <r> removed)` or
`<base>: failed: <reason>`. Prints every line, then exits with the first
failure's code (`server_unreachable` for network and TLS failures).
`-o json`: `[{ "url", "plugins": <n>, "added": [...], "changed": [...],
"removed": [...], "error": null | { "code", "message" } }]`.

**`plugin_unavailable`:** a registered package isn't in the cache
(`<package>@<version> isn't cached`, hint ``Run `dh plugin sync`.``).

**`@deephaven/cli-plugin`** is published, with the `deephaven-cli-plugin` bin:

- `deephaven-cli-plugin build <entry> --out <dir>`: imports the entry once
  (in Node or Bun), validates it, writes `<dir>/plugin.json`, and bundles the
  entry to `<dir>/index.js` with esbuild (`format: "esm"`,
  `platform: "neutral"`, everything bundled). Reads `name` and `version` from
  the nearest `package.json`; `module` is `index.js`.
- Validation errors print `<path>: <problem>` and exit 1, `<path>` being the
  dotted path in the definition (`commands.dbserver.options.class`):
  `default export must come from definePlugin`,
  `name "<n>" must match ^[a-z][a-z0-9-]*$`, `--<flag> is reserved by dh`,
  `output.fields is required for <kind>`,
  `only the last argument can be variadic`,
  `required arguments must come first`, and esbuild's
  `imports Node built-in <module>` for a Node built-in.

**`dh agents`:** views appear under `dh object` with `plugin`,
`pluginKind: "ts"` and `types`.

## 5. `ui` moves to `deephaven.ui`

In deephaven-plugins `plugins/ui/src/js`: section 3's module, unchanged, as a
CLI entry built with `deephaven-cli-plugin build` into `dist/cli/` after the
web build, and `deephaven.cli.spec` in `package.json`. Then in this repo, in
one PR, remove `src/plugins/builtin/ui/`. Its allowlist entries stay.

A worker without the new `deephaven.ui` then has no `ui` views; its
`deephaven.ui` objects are listed by type.

## 6. Command plugins

**`ctx`** for commands adds the server, by profile:

```ts
type CommandContext = InvocationContext & (CoreContext | EnterpriseContext) & {
  console(): Promise<dh.IdeSession>; // only on leaves with `console: true`
};
```

with `CoreContext` and `EnterpriseContext` as in the architecture doc.

| Call | Behavior | Failures (code: message) |
| --- | --- | --- |
| `client()` | Signs in through `requireAuth` on first call; the same client after | — |
| `connection()` | Community: the server | — |
| `core()` with no target | The console's worker, signed in with a `createAuthToken('RemoteQueryProcessor')` token `dh` makes and never exposes | No console: `usage`: `<command> needs a persistent query to connect to` |
| `core(target)` | The worker of the query named (string), with that serial (number), or that `QueryInfo` | No such query: `not_found`: `No persistent query <target>`. Not running: `console_not_ready` |
| `console()` | The console `--console` chooses, by `dh exec`'s rules | As `dh exec`'s targeting |

- A command whose `requires` doesn't match the profile: `usage`,
  `<command> needs an Enterprise profile` (or `a Community profile`).
- The allowlist gains the client, connection and session classes commands
  need, each reviewed against the never-listed members.

**Command sources:** Community `<server>/js-plugins/`; Enterprise
`/iriside/js-plugins/` plus `/iriside/worker-kind/<kind>/plugins/` for each
worker kind whose `protocols` include `Community`. Among them the highest
`version` of a package wins.

**Registration:** commands are registered at startup from the cache, without
connecting.

**Refresh:** the background check runs after any command except plugin
commands, `dh plugin …` and `dh auth login`, when `checked` is older than
`DH_PLUGIN_REFRESH` hours (default `24`; `0` every run; `off` never; any other
value that isn't a non-negative number means `24`). It writes `checked`,
starts `dh plugin sync --no-prompt --profile <active>` detached with stdio
ignored (stderr inherited with `DH_DEBUG`), and doesn't wait.

**`dh auth login`:** after saving the profile, syncs its command sources
before returning (each request with `timeoutMs()`). Commands found:
`✔ Plugins: <noun>, …`; none: no line. Failure is a warning, not a failed
login: `! Couldn't fetch the server's plugins: <reason>. Retry with
\`dh plugin sync\`.` With `-o json`, the login result gains
`"plugins": ["<noun>", …]`, or `null` after a failure.

**`dh agents`:** plugin nouns carry `plugin` (package name) and
`pluginKind: "ts"`.

## Out of scope

- Interacting with objects: clicking, typing, callables, live updates.
- A view showing another view's output nested inside its own.
- Commands discovered from a worker's Python environment.
- Signing plugin packages.
- User-extended allowlists.
- File-system (`shell`) plugins (their own design; see
  [Shared with file-system plugins](../docs/PLUGINS_TS_ARCHITECTURE.md#shared-with-file-system-plugins)).

## Done when

Each item is a behavior the implementation must show. IDs
(`plugins-ts-<area>-<n>`, area `sandbox`, `obj`, `ui`, `src`, `move` or `cmd`)
are stable so tests can reference them: numbers are append-only, and a removed
or moved item's ID isn't reused.

### PR 1: Sandbox and plugin API

- [ ] **plugins-ts-sandbox-1** In a compiled `dh`, plugin code finds
      `process`, `require`, `fetch`, `Bun`, `XMLHttpRequest` and `WebSocket`
      undefined; `import()` and a static `import` fail; and
      `Function("return this")()` returns a global with none of them.
- [ ] **plugins-ts-sandbox-2** With a test allowlist, against a Community
      server, a plugin given a table reads `columns` and a viewport's rows,
      receives three `updated` events from a ticking table, and stops them
      with the returned remover.
- [ ] **plugins-ts-sandbox-3** `constructor`, `__proto__`, and a member or
      class not on the allowlist fail with
      `<Class>.<member> is not available to plugins`.
- [ ] **plugins-ts-sandbox-4** An infinite loop ends as `plugin_failed` after
      `DH_TIMEOUT`; unbounded allocation, unbounded recursion and holding
      100,001 objects each end as `plugin_failed`; `dh` disconnects and exits
      normally in every case.
- [ ] **plugins-ts-sandbox-5** A JS API error reaches the plugin as an
      exception with the API's message; uncaught, it's `plugin_failed` with
      that message, and `DH_DEBUG=1` adds the plugin's stack.
- [ ] **plugins-ts-sandbox-6** The never-listed test fails if any of
      section 1's members is added to the allowlist; the drift test fails for
      a member that isn't in the types.
- [ ] **plugins-ts-sandbox-7** Reading a 1,000-row by 10-column viewport cell
      by cell takes under 3× the time of the same reads in-process; the
      compiled binary grows by under 1 MB.
- [ ] **plugins-ts-sandbox-8** `rows`, `object`, `text` and `none` render for
      people and `-o json` as section 1 says; `human` changes only the
      people's output; a non-data result is `plugin_failed`.
- [ ] **plugins-ts-sandbox-9** `ctx.fail` with each code exits with that
      code's exit and prints its hint; the six new codes appear in
      `dh agents` with their descriptions.
- [ ] **plugins-ts-sandbox-10** Ctrl-C during plugin code ends as `cancelled`
      with `ctx.signal.aborted` true in the plugin; after any run, no listener
      the plugin added fires again.
- [ ] **plugins-ts-sandbox-11** Each run-time `plugin_invalid` case in
      section 1 gives its message.

### PR 2: Objects and the built-in `table`

- [ ] **plugins-ts-obj-1** `dh object` and its `-o json` list each console
      object with its views, or its type when none, as section 2 says;
      `dh console object` is the same.
- [ ] **plugins-ts-obj-2** `dh object table <name>` shows a table through the
      built-in plugin in the sandbox, with the options
      [Tables](../docs/OBJECTS_TABLE.md) defines.
- [ ] **plugins-ts-obj-3** `dh object detail` gives each row of section 2's
      table for a type with that many views and options, and its `-o json`
      shape; a failing view fails `detail` with its error and no stdout.
- [ ] **plugins-ts-obj-4** With a test plugin that has a resolver, an id with
      two segments reaches an object two levels down, and the view run on it
      gets that id as `ctx.object.id` and `null` as `ctx.object.name`.
- [ ] **plugins-ts-obj-5** Each object-id error in section 2's table, and each
      running-a-view error, gives its code, message and hint.
- [ ] **plugins-ts-obj-6** `ctx.childId` builds `<id>/<view>:<locator>` and
      rejects an empty locator, one containing `/`, and a call from a
      resolver; `ctx.viewNames` returns the registered views in order.

### PR 3: The built-in `ui`

- [ ] **plugins-ts-ui-1** On a Community server with `deephaven.ui`,
      `dh object ui-dashboard` on a dashboard holding a `ui.table`, a plotly
      express figure, a stack, a picker and a button prints the tree as in
      section 3, with the hint line.
- [ ] **plugins-ts-ui-2** `dh object ui` on an element prints it with the
      element at the root; `-o json` returns the tree as section 3's JSON,
      with each object's full `id`.
- [ ] **plugins-ts-ui-3** Each `[table:<n>]` it prints opens with
      `dh object table <name>/ui-dashboard:<n>`, and an element's table with
      `<name>/ui-dashboard:<n>/ui:<m>`.
- [ ] **plugins-ts-ui-4** A component that raises during render, and an
      unknown message method, each end as `plugin_failed` (exit 6) with
      section 3's message and no stdout; an element from another web plugin
      is shown by its full name.

### PR 4: Plugin sources

- [ ] **plugins-ts-src-1** A worker serving a package with a view adds that
      view the first time `dh object` runs against its console, with nothing
      cached; after that, `dh object <view> --help` needs no connection.
- [ ] **plugins-ts-src-2** When the worker serves a new version of a view's
      package, the next run uses it, including a new option.
- [ ] **plugins-ts-src-3** A package without `deephaven.cli`, or a source
      without `manifest.json`, adds nothing and isn't an error; each
      `unsupported` case in section 4 is listed with its detail.
- [ ] **plugins-ts-src-4** A package defining `table`, and two packages
      defining the same view name, are each listed `conflict` with section 4's
      detail and add nothing; two packages with differently named views of
      the same type both work.
- [ ] **plugins-ts-src-5** `dh plugin` and `dh plugin -o json` match
      [TypeScript plugins](../docs/PLUGINS_TS.md#managing-plugins) for
      built-ins, `local`, and a console's worker.
- [ ] **plugins-ts-src-6** `dh plugin sync` prints a line per source and
      exits with the first failure's code; packages unused for 30 days are
      removed.
- [ ] **plugins-ts-src-7** `DH_PLUGIN_PACKAGES` runs a local package's view
      with no network request for plugins, and a rebuild is picked up on the
      next run.
- [ ] **plugins-ts-src-8** `deephaven-cli-plugin build` on the authoring
      guide's example writes a spec matching section 4, and each validation
      error in section 4 is produced for its case.
- [ ] **plugins-ts-src-9** Plugin fetches send no credentials, refuse a
      redirect `assertTrusted` rejects, and use the profile's CA.

### PR 5: `ui` moves to `deephaven.ui`

- [ ] **plugins-ts-move-1** With the new `deephaven.ui` on a worker, every
      PR 3 item passes with the plugin's source `console` instead of
      `built-in`.
- [ ] **plugins-ts-move-2** The web UI renders the package's elements and
      dashboards from the same build, with no new console errors.

### PR 6: Command plugins

- [ ] **plugins-ts-cmd-1** A CLI-only package installed in a Core+ worker
      kind's `jsPlugins` directory adds its noun on Enterprise after
      `dh plugin sync`; the web UI loads its `main` without errors.
- [ ] **plugins-ts-cmd-2** Startup registers commands from the cache with no
      network request; `dh --help` and `dh agents` list them with `plugin`
      and `pluginKind: "ts"`.
- [ ] **plugins-ts-cmd-3** Among command sources the higher version of a
      package registers; a noun equal to a built-in, or defined by two
      packages, is listed `conflict`.
- [ ] **plugins-ts-cmd-4** Each `ctx` failure in section 6's table gives its
      code and message; `core("<query>")` reaches a running persistent
      query's worker on Enterprise, and the plugin can't read the token used.
- [ ] **plugins-ts-cmd-5** A `requires: "enterprise"` command on a Community
      profile is `usage` with `<command> needs an Enterprise profile`; one
      with `console: true` takes `--console`.
- [ ] **plugins-ts-cmd-6** The background check starts after an ordinary
      command when due, adds no time to it, runs after every command with
      `DH_PLUGIN_REFRESH=0`, never with `off`, and treats `abc` as 24.
- [ ] **plugins-ts-cmd-7** `dh auth login` prints `✔ Plugins: …` when the
      server has commands, warns and still succeeds when the fetch fails, and
      its `-o json` result has `plugins`.
- [ ] **plugins-ts-cmd-8** `dh plugin` lists command packages with source
      `server` and `command: <noun>` lines.
