# TypeScript plugins design

TypeScript plugins add commands to `dh`. There are two types:

- **Object plugins** add `dh object` views that show console objects of
  given types, such as `dh object table` and `dh object ui-dashboard`.
- **Command plugins** add top-level commands, such as `dh dbserver`.

A plugin is built into `dh` or bundled in a Deephaven web plugin's npm
package and fetched from the server. Either way:

- It runs in a sandbox inside `dh`.
- It reaches the server only through the JS API objects `dh` hands it.
- It can use only the parts of the JS API that `dh`'s adapters expose.

Commands and output are documented in [Objects](OBJECTS.md),
[Deephaven UI Objects](OBJECTS_UI.md), [Table Objects](OBJECTS_TABLE.md),
[TypeScript Plugins](PLUGINS_TS.md) and [Plugins](PLUGINS.md).

## Overview

```mermaid
flowchart LR
  subgraph worker["Core worker"]
    subgraph pkg["Web plugin npm package, at /js-plugins/"]
      direction TB
      spec["CLI spec (JSON)"]
      mod["CLI module (JS)"]
      web["Web module (JS)"]
    end
  end
  webui["Web UI"]
  subgraph session["Core worker console"]
    objs["Objects: tables, widgets"]
  end
  subgraph dh["dh CLI"]
    subgraph builtin["Built-in plugins, embedded"]
      direction TB
      bspec["CLI spec (JSON)"]
      bmod["CLI module (JS)"]
    end
    reg["Registry<br/>(spec only)"]
    rt["QuickJS runtime<br/>per plugin"]
    adapters["Adapters"]
  end
  spec --> reg
  mod --> rt
  bspec --> reg
  bmod --> rt
  web --> webui
  rt -- "proxies" --> adapters
  adapters -- "JS API calls" --> objs
```

| Term | Meaning |
| --- | --- |
| **Plugin** | One npm package's CLI side: a **spec** (what it adds, as JSON) and a **module** (its code) |
| **View** | A `dh object <view>` subcommand that renders objects of given types as text, or JSON with `-o json`. Its output can label objects inside the one rendered (such as a dashboard's tables) with locators its resolver understands |
| **Resolver** | Optional, one per view: turns a locator from that view's output into the object it labels |
| **Source** | Where plugins come from: `built-in`, `console` (the targeted console's worker) or `local` (`DH_CLI_PLUGIN_PACKAGES`) |
| **Adapter** | A class in `dh` that exposes an explicit subset of one JS API class or interface to plugins, under the same names. Adapters ship with `dh` |
| **Proxy** | What the plugin gets in place of an adapter, such as `ctx.object.value` or a value a proxy's method returns. The adapter stays in `dh`; using a member of the proxy calls the adapter, which uses the real JS API object |

## Decisions

- CLI plugins can be built into the CLI or distributed from a Core worker
  using the existing web plugin architecture.
- A spec, separate from the module, says what a plugin adds, so help,
  `dh agents` and argument parsing don't run plugin code.
- Each plugin runs in its own QuickJS (WebAssembly) runtime per command, with
  no access to files, the network or processes.
- Plugins can use only the JS API members `dh`'s adapters expose; anything
  else, including new JS API, is blocked until an adapter adds it. Servers
  can't change them.
- Built-in plugins load through the same loader, sandbox and adapters.
- `dh` builds object ids, not plugins. A resolver gets only its own part of
  an id, such as `1` in `my_dash/ui-dashboard:1`, so one plugin's objects can
  hold another plugin's without either knowing.
- Views are read-only snapshots: each command opens the object again and
  shows its initial state. Nothing is clicked, typed or kept between commands.

## Defining a plugin

A plugin is a JS module whose default export is `definePlugin(...)` from
`@deephaven/cli-plugin`, a new npm package for plugin authors, published
from `packages/cli-plugin/` in this repo. It provides `definePlugin`, the
plugin types and the build command. `definePlugin` returns the definition
unchanged, marked as a plugin. It does no other work; it's there so editors
and `tsc` can check the definition.

For example, the built-in `ui` plugin defines its `ui-dashboard` view like
this (its `ui` view, for `deephaven.ui.Element`, is similar):

```ts
import { definePlugin, type ObjectContext } from "@deephaven/cli-plugin";
// The plugin's own code: open() speaks the deephaven.ui widget protocol
// through the Widget proxy; toTree() and treeLines() format the document.
import { open, toTree, treeLines } from "./document";

// Opens the dashboard and returns its element tree, with an id and the views
// for each object inside it.
async function dashboardTree(ctx: ObjectContext) {
  const doc = await open(ctx.object.value);
  return toTree(doc, (locator, type) => ({
    id: ctx.childId(locator),
    views: ctx.viewNames(type),
  }));
}

export default definePlugin({
  // dh versions the plugin supports, as an npm semver range. Prereleases
  // count as their release: 3.2.0-rc.1 and 3.2.0-alpha.1 both satisfy this.
  cliVersion: ">=3.2.0",
  views: {
    "ui-dashboard": {
      description: "Show a deephaven.ui dashboard as a tree.",
      types: ["deephaven.ui.Dashboard"],
      fields: { tree: { type: "object", description: "The element tree." } },

      // Called for `-o json`: returns an object with the declared fields.
      async json(ctx) {
        return { tree: await dashboardTree(ctx) };
      },

      // Called without `-o json`: returns the lines to print.
      async lines(ctx) {
        return [
          ...treeLines(await dashboardTree(ctx)),
          "",
          `Open one: \`dh object detail ${ctx.childId("<locator>")}\``,
        ];
      },

      // Called for an id like my_dash/ui-dashboard:1: returns object 1.
      async resolve(ctx, locator) {
        const doc = await open(ctx.object.value);
        return (
          doc.exportedObjects[Number(locator)] ??
          ctx.fail("not_found", `${ctx.object.id} has no object ${locator}`)
        );
      },
    },
  },
});
```

The build copies `definePlugin` and anything else the plugin imports into one
file, so the module `dh` loads has no imports.

### Plugins and views

```ts
interface Plugin {
  cliVersion: string;                     // npm semver range of supported dh versions
  views: Record<string, View>;            // keyed by view name
}

interface View {
  description: string;
  types: string[];                        // object types, as the server names them
  fields: Record<string, Field>;          // the top-level keys json returns

  help?: string;                          // longer --help text
  options?: Record<string, Option>;

  json(ctx: ObjectContext): Promise<object>;       // what -o json prints
  lines?(ctx: ObjectContext): Promise<string[]>;   // printed without -o json
  // Makes the view a resolver: returns the object a locator labels.
  resolve?(ctx: ObjectContext, locator: string): Promise<unknown>;
}

type Field = {
  type: "string" | "number" | "boolean" | "object" | "array";
  description: string;
  nullable?: boolean;
};

type Option = BooleanOption | StringOption | NumberOption;

type StringOption = ValueOption<"string", string>;
type NumberOption = ValueOption<"number", number>;

interface BooleanOption {
  type: "boolean";
  description: string;
  default?: boolean;                      // if true, --no-<name> turns it off
}

type ValueOption<T, V> = {
  type: T;
  description: string;
  choices?: V[];
  required?: boolean;
} & (
  | { multiple?: false; default?: V }
  | { multiple: true; default?: V[] }     // repeatable; the value is an array
);
```

- **`json` and `lines`:** `dh` calls one of them per command: `json` with
  `-o json`, `lines` without. A view with no `lines` shows `json`'s result as
  `key: value` lines, one per field, with nested values as JSON. Each does
  only the work its output needs; to share work, call a helper from both, as
  `dashboardTree` does above.
- **`fields`:** describe the top level of `json`'s result. Describe deeper
  shapes in the field's `description` and the view's user doc, as
  the [`ui` JSON docs](OBJECTS_UI.md#json) do for `tree`.
- **`types`:** the object types this view shows. `dh` lists the view for
  objects of these types and runs it only for them; any other type fails as
  `usage`. Other plugins can show the same types under their own view names.
- **`resolve`:** optional. Defining it makes the view a resolver: it turns
  a locator this view showed back into the object it labels, so ids such as
  `my_dash/ui-dashboard:1` work.

### `ctx`

`dh` passes a `ctx` as the first argument to `json`, `lines` and `resolve`:

```ts
interface ObjectContext {
  options: Record<string, string | number | boolean | string[] | number[] | undefined>;
  profile: { name: string; server: string; kind: "enterprise" | "community"; user: string };
  signal: { readonly aborted: boolean };  // Ctrl-C
  progress(message: string): void;        // like dh's own progress: stdout, or stderr with -o json
  fail(code: "usage" | "not_found" | "conflict" | "permission_denied" | "plugin_failed",
       message: string, hint?: string): never;

  object: { name: string | null; type: string; id: string; value: unknown };
  view: string;                           // the view being run
  childId(locator: string): string;       // views only: <object.id>/<view>:<locator>
  viewNames(type: string): string[];      // views for a type: built-ins first, then by name
}
```

- **`object.value`** is the object as a proxy, such as a `dh.Table` or
  `dh.Widget`. It's the only part of the server a view or resolver can reach.
- **`object.name`** is the object's console name, or `null` for an object
  reached through a locator. **`object.id`** is the
  [object id](OBJECTS.md#object-ids) it was reached by.
- **`childId(locator)`** gives the id of an object the view shows. Views use
  it rather than building ids themselves.
- **`viewNames(type)`** lists the views for a type, so a view can label
  objects the way `dh object` lists them.
- **Tables:** rules every table display must follow, such as the limits and
  output in [Table Objects](OBJECTS_TABLE.md), are enforced by `dh`, not by
  each plugin. `ctx` will provide helpers that a view passes a table proxy
  to, coming with `table`'s row and column options.

### View rules

- **Names:** lowercase letters, digits and `-`, starting with a letter
  (`^[a-z][a-z0-9-]*$`), and not `detail`.
- **Options:** a key like `maxRows` becomes `--max-rows`. A boolean that
  defaults to `true` is turned off with `--no-<name>`. The object id and the
  console come from the CLI, not from plugin options. These flags are
  reserved: `-h`/`--help`, `-o`/`--output`, `--profile`, `--no-prompt`,
  `--no-input`, `--console`.
- **Locators:** the plugin chooses their format, but a locator can't be empty
  or contain `/`.
- **Resolvers** return the object as the JS API gives it. A widget's
  `exportedObjects` are `dh.WidgetExportedObject`s: references to objects
  the widget holds, not the objects themselves. A resolver can return one
  as is; `dh` fetches the object it refers to, such as a `dh.Table`, and
  takes the object's type from the reference's `type`.
- **Errors:** `ctx.fail(code, message, hint?)` fails the command with that
  error code. Anything else the plugin throws fails it as `plugin_failed`,
  with the error's message.

## Resolving an object id

What happens for `dh object table my_dash/ui-dashboard:1`, a table inside a
dashboard:

```mermaid
sequenceDiagram
  participant U as User
  participant D as dh
  participant UI as ui plugin
  participant T as table plugin
  participant W as Core worker
  U->>D: dh object table my_dash/ui-dashboard:1
  Note over D,W: my_dash: the console object
  D->>W: fetch my_dash
  W-->>D: Widget (deephaven.ui.Dashboard)
  Note over D,W: /ui-dashboard:1: the ui-dashboard view handles deephaven.ui.Dashboard<br/>and has a resolver, so dh uses it to resolve locator 1
  D->>UI: resolve(ctx.object.id = my_dash, "1")
  UI->>W: open the dashboard (through proxies)
  W-->>UI: document, with its exported objects
  UI-->>D: exported object 1
  D->>W: fetch exported object
  W-->>D: Table
  Note over D,W: table: the id ends at this Table, so nothing is left to resolve.<br/>The table view handles Table, so dh uses it to show the object
  D->>T: lines(ctx.object.id = my_dash/ui-dashboard:1)
  T-->>D: lines
  D-->>U: the table as text
```

- `dh` reads the id left to right. The name gives the first object. Each
  `/<view>:<locator>` part passes the current object and the locator to that
  view's resolver, which returns the next object; the view must handle the
  current object's type and have a resolver. The command's view, here
  `table`, shows the last object. The errors are documented in
  [Objects](OBJECTS.md#errors).
- Each plugin's runtime stays open until the command ends, so the objects it
  resolved, and the dashboard holding them, stay usable.

## Packaging in a web plugin

CLI plugins extend Deephaven's existing web plugins rather than adding a new
way to ship code. A web plugin is an npm package, and the server already
serves the whole package, `package.json` included, at
`<base>/<package name>/`. A CLI plugin adds two files to that package and a
`deephaven.cli` section to its `package.json`:

```text
@deephaven/js-plugin-ui/
  dist/index.js          # the web module (main)
  dist/cli/plugin.json   # the CLI spec, written by the build
  dist/cli/index.js      # the CLI module: one self-contained ES module
  package.json           # "deephaven": { "cli": { "spec": "dist/cli/plugin.json" } }
```

- **`package.json`** points to the spec with `deephaven.cli.spec`, a path
  inside the package. `dh` reads nothing else from it.
- **The web plugin manifest doesn't change.** `dh` finds the CLI side in each
  package's own `package.json`.
- **Building:** the new `@deephaven/cli-plugin` npm package includes a
  `deephaven-cli-plugin` command that turns the plugin's source into the two
  CLI files:

  ```sh
  deephaven-cli-plugin build src/cli/index.ts --out dist/cli
  ```

  - **Input:** the plugin's entry file, TypeScript or JavaScript. Types are
    removed, not checked; run `tsc` to check them.
  - **Checks:** the definition must be valid. For a problem it prints
    `<path>: <problem>`, where `<path>` points into the definition (such as
    `views.ui-dashboard.types`), and exits 1.
  - **Output:** `dist/cli/index.js`, the plugin and everything it imports in
    one file, and `dist/cli/plugin.json`, the spec taken from the
    definition.
- **Built-in plugins** are the same two files, built by `bun run build` and
  embedded in `dh`.

The spec, `plugin.json`:

| Field | Value |
| --- | --- |
| `apiVersion` | Plugin API version: `1`. The build writes the one its `@deephaven/cli-plugin` provides |
| `cliVersion` | The `dh` versions the plugin supports: an npm semver range (such as `>=3.2.0 <4.0.0` or `^3.2.0`), checked with `Bun.semver.satisfies` against `dh`'s version without any prerelease suffix, so `3.1.1-rc.2` counts as `3.1.1` |
| `name`, `version` | The package's; must match the web plugin manifest |
| `module` | The module's path, relative to `plugin.json` and inside the package |
| `digest` | `sha256:<hex>` of the module, checked before it runs |
| `views` | One entry per view: `{ name, description, help?, types, resolver: boolean, options, fields }`, with `options` as `[{ key, flags, type, description, multiple?, choices?, required?, default? }]` |

- `dh` ignores fields it doesn't know.
- If `dh` doesn't support the `apiVersion`, or isn't in the
  `cliVersion` range, the package is listed as `unsupported` and not used.

## Loading

When `dh object` runs (except with `--help`), `dh` does this before reading
its arguments:

1. Finds the target console, and registers the built-in plugins.
2. Fetches `<worker>/js-plugins/manifest.json`. A `404` means the worker has
   no plugins. On Enterprise, `<worker>` is the console's
   `designated.jsApiUrl` without `jsapi/dh-core.js`; on Community, it's the
   server.
3. For each package it hasn't cached at that version, fetches its
   `package.json`. Without `deephaven.cli`, it isn't a CLI plugin. Otherwise
   `dh` fetches the spec and the module, and checks the module's digest. If
   any of these can't be fetched, the package is listed as `unavailable` and
   not used.
4. Registers the worker's views.

- **Requests** send no credentials and time out after `DH_CLI_TIMEOUT`. They
  follow `dh`'s usual trust rules: `https:` (or `http:` for localhost), the
  profile's CA, and `assertTrusted` on every redirect.
- **`--help`** uses the cache, and only fetches if that console has no cache
  yet.
- **Cache:** packages are cached by name and version and shared across
  workers, since a published npm version never changes.
- **Name conflicts:** when two packages define the same view name, a built-in
  plugin takes priority; between two other packages, neither is used. Each non-built-in
  package involved is turned off completely and listed as `conflict`.
- **Local packages:** `DH_CLI_PLUGIN_PACKAGES` lists package folders, separated by
  `:` (`;` on Windows). `dh` reads them in place on every run, without
  caching. Each one replaces any package with the same name, and its source is
  `local`.

## Sandbox

Plugin code runs in a QuickJS runtime inside `dh`:

- **No system access:** no `process`, `require`, `fetch`, `Bun`, network,
  files or loading other modules; any `import` fails. A plugin can only use
  what its `ctx` gives it.
- **Limits:** 256 MiB of memory, a 1 MiB stack, 100,000 proxies in use at
  once, and `DH_CLI_TIMEOUT` for any stretch of plugin code that doesn't wait.
  Time spent waiting on the server doesn't count.
- **Cleanup,** when the command ends, for each runtime, newest first: remove
  its event listeners, release its proxies, shut down the runtime, then close
  any connections `ctx` opened. Events arriving after that are dropped.

### Adapters

Plugins reach the JS API only through adapters: classes in
`src/plugins/adapters/`, one for each JS API class or interface plugins may
use. An adapter is part of `dh`, not of any plugin; plugins and servers can't
add to or change them. Each exposes an explicit subset of its type's members,
under the same names and with the same behavior, and wraps what they return
in adapters too. For example:

```ts
class TableAdapter extends Adapter {
  static readonly typeName = "Table";
  readonly #table: dh.Table;

  get size(): number {
    return this.#table.size;
  }

  get columns(): ColumnAdapter[] {
    return this.#table.columns.map((c) => new ColumnAdapter(this.scope, c));
  }

  async getViewportData(): Promise<ViewportDataAdapter> {
    return new ViewportDataAdapter(this.scope, await this.#table.getViewportData());
  }
}
```

- **What `dh` hands plugins** is always an adapter or plain data, never a JS
  API object. `dh` picks the adapter from what it knows: the type the server
  reports for a console object, or the member that returned the value.
- **Members:** a plugin can use the public members its adapter defines, and
  nothing else. Any other member, including `constructor`, `__proto__` and
  `prototype`, throws `<Class>.<member> is not available to plugins`, where
  `<Class>` is the JS API name, such as `Table`.
- **Events:** an adapter's `addEventListener` takes only the events it lists,
  and wraps each event and its `detail` in adapters. Any other event throws
  `<Class>.addEventListener: event <name> is not available to plugins`.
- **Arguments:** an adapter checks what the plugin passes. A value it can't
  take, such as a plain object where it needs a `Column`, throws
  `<Class>.<member> was given a value it can't use`.
- **Table cells:** the JS API declares `Row.get` as returning `any`. Its
  adapter wraps a cell by its column's type: `long` in a `LongWrapper`
  adapter, `java.time.Instant` and `java.time.ZonedDateTime` in a
  `DateWrapper` adapter, and `java.time.LocalDate`, `java.time.LocalTime`,
  `java.math.BigDecimal` and `java.math.BigInteger` in theirs. Primitive cells
  pass as they are; any other object cell is passed as its text.
- **Drift:** each adapter declares the JS API type it exposes, and `tsc`
  checks that every member it defines exists on that type in
  `@deephaven/jsapi-types` or `@deephaven-enterprise/jsapi-types`.
- **Deviations** from the JS API are made only where a member's JS API form
  can't cross the sandbox, such as `DateWrapper.asDate()`, which returns a
  `Date`; that member is left out. The plugin types in
  `@deephaven/cli-plugin` document each one.
- Adapters and members are added only when a plugin needs them, and reviewed
  with that plugin.
- Members that sign in, create or read credentials, or share objects with
  other sessions are never exposed, on any adapter. Examples include `login`,
  `relogin`, `createAuthToken`, `challengeResponse`, `getChallengeNonce`,
  `getRefreshToken`, `shareObject` and `getSharedObject`.

### Values passed to and from plugins

| `dh` passes | The plugin gets |
| --- | --- |
| A primitive: `string`, `number`, `boolean`, `null`, `undefined`, `bigint` | The same value |
| An array or plain object | A copy |
| A typed array | A copy, as an array of numbers |
| An adapter | A proxy |
| A function, such as the one `addEventListener` returns | A function in the plugin that calls it, converting arguments and the result by these same rules |
| A promise | A promise in the plugin. When it resolves, its value is converted by these same rules; for example, a promise of a `TableAdapter` resolves to a proxy |
| Anything else | An error: `<Class>.<member> returned a value plugins can't use` |

- **Values the plugin passes back:** plain data as is, a proxy as the
  adapter it stands for, and a function as a callback into the plugin.
- **JS API errors** reach the plugin as an `Error` with the same message.

## Acceptance criteria

Each criterion is a behavior the implementation must prove, with an ID that
never changes and is never reused. Prove each one with automated tests where
practical; a criterion marked `manual` is proven by a run transcript in the PR
instead. Tests and PRs refer to criteria by ID, such as
`it("obj-3: detail with several views lists them", …)`.

### Sandbox

- **sandbox-1** In plugin code, `process`, `require`, `fetch`, `Bun`,
  `XMLHttpRequest` and `WebSocket` are undefined, including on the global
  object from `Function("return this")()`. Static and dynamic `import` fail.
- **sandbox-2** With a ticking table, a plugin reads the table's `columns`
  and a viewport's rows, gets three `updated` events, and stops them with the
  function `addEventListener` returned.
- **sandbox-3** Using a member its adapter doesn't define, or
  `constructor`, `__proto__` or `prototype`, throws a `TypeError`:
  `<Class>.<member> is not available to plugins`. Listening to an event the
  adapter doesn't list throws
  `<Class>.addEventListener: event <name> is not available to plugins`.
- **sandbox-4** Values pass as
  [Values passed to and from plugins](#values-passed-to-and-from-plugins)
  says. A JS API value plugins can't receive throws
  `<Class>.<member> returned a value plugins can't use`, and a plugin value
  the JS API can't take throws
  `<Class>.<member> was given a value it can't use`.
- **sandbox-5** Each of these fails the command as `plugin_failed`,
  and `dh` still disconnects and exits normally:
  - an infinite loop, after `DH_CLI_TIMEOUT`, with
    `<package>: plugin code ran for more than <n> s without yielding`
  - running out of memory
  - infinite recursion
  - 100,001 proxies in use, with
    `<package>: more than 100000 JS API objects in use`

  Waiting longer than `DH_CLI_TIMEOUT` on a server call doesn't fail.
- **sandbox-6** A JS API error reaches the plugin as an `Error` with
  the API's message. If the plugin doesn't catch it, the command fails as
  `plugin_failed` with that message, and `DH_CLI_DEBUG=1` adds the plugin's stack
  trace.
- **sandbox-7** Ctrl-C while plugin code runs ends the command as
  `cancelled`, and the plugin sees `ctx.signal.aborted` as true. After a
  command, no event listener the plugin added fires again.
- **sandbox-8** A test fails if any adapter exposes a member from
  [Adapters](#adapters) that's never exposed. `bun run check` fails if an
  adapter defines a member that isn't on its JS API type.
- **sandbox-9** `manual` Reading a 1,000-row, 10-column viewport one cell at
  a time is timed inside and outside the sandbox. The PR records both, and
  review approves the result or asks for improvements.
- **sandbox-10** When one command runs two plugins, a global one sets
  is undefined in the other.
- **sandbox-11** The compiled `dh` runs a built-in plugin with no files
  beside it.
- **sandbox-12** A message listener on a real widget gets the event and its
  `detail` as proxies, and reads `getDataAsString()` and `exportedObjects`.
- **sandbox-13** On a real table, `Row.get` gives `long`, `Instant`,
  `BigDecimal` and `BigInteger` cells as proxies with their wrapper's
  `asNumber()` and `toString()`, and other cells as primitives.

### Plugin API

- **api-1** `dh` calls a view's `json` with `-o json` and its `lines`
  without, never both in one command. With no `lines`, it prints `json`'s
  result as `key: value` lines. These fail as `plugin_failed`:
  - a `json` result that isn't a plain object with each declared field, of
    its type or `null` if `nullable`:
    `<package>: result doesn't match fields`
  - a `lines` result that isn't an array of strings:
    `<package>: lines() didn't return an array of strings`
- **api-2** `ctx.fail` with each error code exits with that code's
  exit status and prints the hint. A plugin that throws anything else fails
  as `plugin_failed` with the error's message. Every code in
  [TypeScript Plugins](PLUGINS_TS.md#errors) appears in `dh agents`.
- **api-3** These fail as `plugin_invalid`:
  - a module whose digest doesn't match:
    `<package>: module doesn't match its digest`
  - a default export not made with `definePlugin`:
    `<package>: module's default export isn't a plugin`
  - a module missing a view or resolver its spec lists:
    `<package>: module has no <view>` or
    `<package>: module has no resolver for <view>`
  - a `deephaven.cli.spec` or `module` path outside the package:
    `<package>: <path> is outside the package`
  - a spec whose `name` or `version` differs from the manifest's:
    `<package>: spec doesn't match the manifest`
- **api-4** `dh object <view> --help`, `dh agents` and an argument
  error in `dh object <view>` don't start a plugin runtime.
- **api-5** With a test view's options, `maxRows` is `--max-rows`, a
  boolean that defaults to `true` is turned off with `--no-<name>`, and a
  `multiple` option collects its repeats into an array. A value not in
  `choices`, a number option given `abc`, and a missing `required` option
  each fail as `usage` in `dh object <view>` without starting the plugin.
- **api-6** `ctx.progress` prints like `dh`'s own progress: on stdout, or on
  stderr with `-o json`. `ctx.profile` is the command's profile.

### Objects

- **obj-1** `dh object`, with and without `-o json`, matches
  [Listing](OBJECTS.md#listing). `dh console object` is the same command.
- **obj-2** `dh object table <name>`, with and without `--reverse`, on a
  small table and on one over both [limits](OBJECTS_TABLE.md#limits), matches
  [Table Objects](OBJECTS_TABLE.md), running the built-in plugin in the
  sandbox.
- **obj-3** `dh object detail` gives each hint case in
  [Any object](OBJECTS.md#any-object-dh-object-detail), and its `-o json`
  shape. When the view fails, `detail` fails with the same error and prints
  no result.
- **obj-4** With a test plugin that has a resolver, an id with two
  `/<view>:<locator>` parts reaches an object two levels down. The view run on
  it gets that id as `ctx.object.id`, and `null` as `ctx.object.name`.
- **obj-5** Each example in [Objects errors](OBJECTS.md#errors) gives
  that output and error code.
- **obj-6** `ctx.childId(locator)` returns `<id>/<view>:<locator>`. An
  empty locator, or one containing `/`, fails as `plugin_failed` with
  `<package>: locator "<locator>" can't be empty or contain /`. Calling it
  from a resolver fails with `<package>: childId is only for views`.
  `ctx.viewNames` lists built-in views first, then the rest by name, or `[]`.

### `ui`

- **ui-1** On a server with `deephaven.ui`, `dh object ui-dashboard` on
  a dashboard holding a `ui.table`, a plotly express figure, a stack, a picker
  and a button prints [The tree](OBJECTS_UI.md#the-tree), with the hint line.
- **ui-2** `dh object ui` on an element prints it at the root. Its
  `-o json` matches [JSON](OBJECTS_UI.md#json), with each object's full `id`.
- **ui-3** Each `[table:<n>]` opens with
  `dh object table <name>/ui-dashboard:<n>`, and a table inside an element
  with `<name>/ui-dashboard:<n>/ui:<m>`. Locators match `deephaven.ui`'s
  `__dhObid`.
- **ui-4** A component that raises an error while rendering, and an
  unknown message method, each give [`ui` errors](OBJECTS_UI.md#errors) and
  print no result.
- **ui-5** An element from another web plugin is shown by its full
  name.

### Sources

- **src-1** The first time `dh object` targets a console whose worker
  serves a package with a view, that view is available. After that,
  `dh object <view> --help` makes no network request.
- **src-2** When the worker serves a new version of a package, the next
  `dh object` run uses it, including any new option.
- **src-3** A package without `deephaven.cli`, or a worker without
  `manifest.json`, adds nothing and isn't an error. Unsupported packages are
  listed with `Plugin API <n>; this dh supports 1.` or
  `Needs dh <range>; this is <version>.` An `rc` build such as `3.1.1-rc.2`
  uses a package whose `cliVersion` is `>=3.1.1`. Spec fields `dh` doesn't
  know are ignored.
- **src-10** A package whose `package.json`, spec or module the worker
  lists but doesn't serve is listed as `unavailable` with
  `<url> returned <status>.` and adds nothing.
- **src-4** Packages that define the same view name are listed as
  `conflict` and add nothing:
  - a package that defines a `table` view:
    `The built-in table plugin already defines a view named "table".`
  - two packages that define the same view name, each with:
    `<other package> also defines a view named "<name>".`

  Two packages with differently named views for the same type both work.
- **src-5** `dh plugin` and `dh plugin sync`, with and without
  `-o json`, match [Managing plugins](PLUGINS.md#managing-plugins) for
  built-in, `local` and worker plugins.
- **src-6** With `DH_CLI_PLUGIN_PACKAGES`, a local package's view runs without
  `dh` fetching that package's files from the worker, and a rebuild is picked
  up on the next run.
  It replaces the worker's package of the same name and is listed as `local`.
- **src-7** `deephaven-cli-plugin build`, from the `ui` plugin's `.ts`
  entry, writes a spec matching [Packaging](#packaging-in-a-web-plugin) and a
  module with no imports. It fails with `<path>: <problem>` for:
  - a default export not made with `definePlugin`
  - an invalid view name or a reserved flag
  - missing `fields`
  - an import of a Node built-in module
  - a `boolean` option with `multiple`
  - an option `default` that's an array without `multiple` (or not one with
    it), isn't in `choices`, or is set with `required`
- **src-8** Plugin requests send no credentials, use the profile's
  CA, time out after `DH_CLI_TIMEOUT`, and refuse `http:` to a host other than
  localhost and a redirect `assertTrusted` rejects.
- **src-9** On Enterprise, `dh` fetches `js-plugins/manifest.json`
  from the console's `designated.jsApiUrl` without `jsapi/dh-core.js`.

### `ui` in `deephaven.ui`

- **move-1** With the new `deephaven.ui` on a worker and the built-in
  `ui` plugin removed, every `ui` criterion passes, with source `console`.
- **move-2** `manual` The web UI shows `deephaven.ui` elements and dashboards
  from the same package build, with no new errors in the browser console.
