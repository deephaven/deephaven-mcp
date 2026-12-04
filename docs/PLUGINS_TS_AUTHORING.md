# Writing a TypeScript plugin

A TypeScript plugin is a module in a Deephaven web plugin's npm package that
adds object views (`dh object <view>`), each optionally with a resolver,
commands, or both. This page covers writing, building, testing and
installing one. Using plugins is in
[TypeScript plugins](PLUGINS_TS.md); the design is in
[TypeScript plugins architecture](PLUGINS_TS_ARCHITECTURE.md).

## The shape of a plugin

This is the `ui` plugin, built into `dh` until it moves into
`@deephaven/js-plugin-ui`, plus a hypothetical `dh dbserver` command. Built-in
plugins use the same API.

```ts
// src/cli/index.ts
import { definePlugin, type ObjectView } from "@deephaven/cli-plugin";

// Shared by both views: deephaven.ui elements and dashboards show the same way.
const view = (description: string, type: string): ObjectView => ({
  description,
  types: [type],
  output: {
    kind: "object",
    fields: { tree: { type: "object", description: "The element tree." } },
  },
  async run(ctx) {
    const document = await open(ctx.object.value); // your protocol code
    // Each object the document holds gets an id from dh, and a label from
    // the views dh knows for its type.
    return {
      tree: toTree(document, (locator, type) => ({
        id: ctx.childId(locator),
        views: ctx.viewNames(type),
      })),
    };
  },
  human: (result, ctx) => [
    ...treeLines(result.tree),
    "",
    `Open one: \`dh object detail ${ctx.childId("<locator>")}\``,
  ],
  // Turns a locator this view showed into the object it labels.
  async resolve(ctx, locator) {
    const document = await open(ctx.object.value);
    const object = document.exportedObjects[Number(locator)];
    return object ?? ctx.fail("not_found", `${ctx.object.id} has no object ${locator}`);
  },
});

export default definePlugin({
  dh: ">=3.2.0",

  views: {
    ui: view("Show a deephaven.ui element as a tree.", "deephaven.ui.Element"),
    "ui-dashboard": view("Show a deephaven.ui dashboard as a tree.", "deephaven.ui.Dashboard"),
  },

  commands: {
    // `dh dbserver`: a noun that lists, as built-in nouns do.
    dbserver: {
      description: "List the cluster's query and merge servers.",
      requires: "enterprise",
      options: {
        class: { type: "string", description: "Only servers of this class, e.g. Query or Merge." },
      },
      output: {
        kind: "rows",
        fields: {
          name: { type: "string", description: "Server name." },
          host: { type: "string", nullable: true, description: "Host; null for a group." },
          port: { type: "number", nullable: true, description: "Port; null for a group." },
          type: { type: "string", description: "DISPATCHER or GROUP." },
          class: { type: "string", description: "Server class." },
        },
      },
      async run(ctx) {
        // requires: "enterprise", so ctx is an EnterpriseContext.
        const client = await ctx.client();
        const wanted = ctx.options.class?.toLowerCase();
        return (await client.getDbServers())
          .filter((s) => !wanted || s.serverClass.toLowerCase() === wanted)
          .map((s) => {
            const group = s.type === "GROUP"; // a group's host and port are placeholders
            return {
              name: s.name,
              host: group ? null : s.host,
              port: group ? null : s.port,
              type: s.type,
              class: s.serverClass,
            };
          });
      },
    },
  },
});
```

- **`views`** adds `dh object` subcommands. `types` are the object types a
  view shows, as the server names them (`dh object -o json` shows them); a
  view may list several. Other plugins can add views of the same types, but
  view names are unique across plugins and can't be built-in commands such
  as `detail`. `dh` supplies the `<object-id>` argument and `--console`;
  declare only your own options. `dh object detail` runs your view with
  default options only when it's the type's only view and has no `required`
  option; otherwise it points to it.
- **`resolve`**, optional, makes the view's locators work in
  [object ids](OBJECTS.md#object-ids): `dh` calls it with the object and a
  locator the view showed, and it returns the object the locator labels, as
  the JS API gives it (here a `dh.WidgetExportedObject`, which carries its
  type). Locators are yours to define, but can't be empty or contain `/`.
  Never build an id yourself: `ctx.childId(locator)` returns it. An unknown
  locator is `ctx.fail("not_found", …)`.
- **`commands`** adds top-level nouns. A command with `commands` is a group;
  one with `run` is a leaf, and a noun can be a leaf itself, as `dbserver` is.
  `requires` is `enterprise`, `community` or `any` (the default), and narrows
  `ctx` to match. A leaf with `console: true` gets `ctx.console()` and the
  `--console` option.
- **Arguments** are a list: `args: [{ name: "query", description: "…",
  optional?: true, variadic?: true }]`, in order. They arrive in `ctx.args`.
- **Options** are `string`, `number` or `boolean`, with `multiple`,
  `choices`, `required` and `default`. Keys are camelCase in code and
  `--kebab-case` on the command line; a boolean that defaults to `true` is
  turned off with `--no-<name>`. Flags `dh` owns can't be used: `-h`/`--help`,
  `-o`/`--output`, `--profile`, `--no-prompt`, `--no-input` and `--console`.
- **Output** declares what `-o json` returns, which `--help` and `dh agents`
  document: `rows`, `object`, `text` or `none`. A leaf's optional `human`
  replaces the default rendering for people; it never changes `-o json`.
- **Help:** `description` is the one-line summary. An optional `help` string
  is shown below the usage in `--help`.
- **Errors:** throw, or call `ctx.fail(code, message, hint?)` with one of
  `usage`, `not_found`, `conflict`, `permission_denied` or `plugin_failed`.

### `ctx`

Every call gets what the command was invoked with: the parsed `args` and
`options`, the active `profile`, `json` (true with `-o json`),
`progress(message)` (stderr, silent with `-o json`), `signal` (aborted on
Ctrl-C) and `fail`.

Object views and resolvers reach only the object they're given (below).
Commands reach the server, and their `ctx` is one of two kinds, told apart by
`ctx.kind`:

```ts
interface CoreContext {
  kind: "core";
  dh: CoreApi; // the Core JS API module of this server or worker
  client(): Promise<AuthenticatedCoreClient>;
  connection(): Promise<dh.IdeConnection>;
}

interface EnterpriseContext {
  kind: "enterprise";
  dh: EnterpriseApi; // the Enterprise JS API module of the cluster
  client(): Promise<AuthenticatedEnterpriseClient>;
  // A Core+ worker: a persistent query's name, serial or QueryInfo;
  // omitted, the console's worker.
  core(target?: string | number | QueryInfo): Promise<CoreContext>;
}
```

- **Community** profiles get a `CoreContext` for the server.
- **Enterprise** profiles get an `EnterpriseContext` for the cluster, and
  `core()` for each worker, signed in with your profile. Each worker's
  `CoreContext` has that worker's own `dh`, since workers can run different
  versions.
- **`dh`** is for values, such as `FilterValue`, formats and event names.
  Connecting goes through `client()`, `connection()` and `core()`.
- The target for `core` comes from your own arguments, such as a `<query>`
  argument, or from data you read, such as a `QueryInfo` from
  `client.getKnownConfigs()`.

A command with `console: true` also gets `console()`: the console
`--console` chooses (`dh.IdeSession`), for running code.

Object views and resolvers get, instead of a server:

| `ctx` | What it is |
| --- | --- |
| `object` | `{ name, type, id, value }`: the object being shown or resolved. `value` is the object as the JS API gives it, such as a `dh.Widget` or `dh.Table`. `id` is its [object id](OBJECTS.md#object-ids); `name` is its console name, or `null` for an object reached through a locator |
| `view` | The name of the view being run, such as `ui-dashboard` |
| `childId(locator)` | The object id for a locator this view shows, such as `my_dash/ui-dashboard:1`. Only while the view runs |
| `viewNames(type)` | The views `dh` knows for a type, such as `["table"]`, or `[]`. Label the objects you show with it, falling back to the type |

All of it is typed by `@deephaven/cli-plugin`, which re-exports the types
from `@deephaven/jsapi-types`, `@deephaven-enterprise/jsapi-types` and
`@deephaven-enterprise/client-utils`. From there it's the ordinary JS API.

## What runs where

Your module runs in a sandbox inside `dh`, not in Node or a browser:

- **No Node or browser APIs:** no `fs`, `process`, `fetch`, `window` or
  `document`, and no `import` at run time. Bundle every dependency, and use
  only ones that don't need those.
- **Only allowlisted JS API works.** Each object you hold is a stand-in, and
  `dh` allows only the classes and members on its allowlist. Anything else
  fails with `<Class>.<member> is not available to plugins`. If you need one
  that's missing, ask for it to be added to `dh`'s allowlist. Members that
  handle credentials are never added.
- **Values are copies.** Reading many cells one at a time is slower than in a
  browser; read a viewport once and work from the rows.
- **Limits:** 256 MiB of memory, 100,000 JS API objects held at once, and no
  stretch of synchronous code longer than `DH_TIMEOUT` (default 30 s).
- **Cleanup is automatic:** when your command ends, `dh` removes your
  listeners and closes what `ctx` opened.

## Building

```sh
npm install --save-dev @deephaven/cli-plugin
npx deephaven-cli-plugin build src/cli/index.ts --out dist/cli
```

The build bundles the module and its dependencies into one ES module,
`dist/cli/index.js`, and writes `dist/cli/plugin.json`: everything `dh` needs
to list your commands and options without running your code. Run it after the
web build. A dependency on Node built-ins, a reserved flag or an invalid name
fails the build with `<path>: <problem>`.

Declare it in `package.json`, and make sure `files` includes it:

```json
{
  "name": "@deephaven/js-plugin-ui",
  "main": "dist/index.js",
  "files": ["dist"],
  "deephaven": { "cli": { "spec": "dist/cli/plugin.json" } }
}
```

### A CLI-only plugin

A package with commands but no web side still needs a `main`, because the web
UI loads every plugin's `main`. Make it register nothing:

```js
// dist/index.js
module.exports = { name: "@example/dh-dbserver", type: "MultiPlugin", plugins: [] };
```

## Testing locally

Point `dh` at your package directory instead of a server:

```sh
DH_PLUGIN_PACKAGES=~/src/dh-dbserver dh plugin
DH_PLUGIN_PACKAGES=~/src/dh-dbserver dh dbserver
```

`DH_PLUGIN_PACKAGES` takes one or more package directories, separated by `:`
(`;` on Windows). Each is read in place, as if served, and replaces a package
of the same name from any source, for both commands and object views. Rebuild
and run again; nothing is cached.

Core's development registration (`deephaven.jsPlugins.<name>=<dir>`) doesn't
serve `package.json`, so `dh` doesn't find plugins through it yet; use
`DH_PLUGIN_PACKAGES` for the CLI side.

## Installing

Install the package the way web plugins are installed. What decides where
`dh` finds it:

| Server | To provide | Install it |
| --- | --- | --- |
| Community | Either | As a Python package that registers the JS plugin (as `deephaven.ui` does), or in the server's `<configDir>/js-plugins/` with an entry in its `manifest.json` |
| Enterprise | Object views | In the Python environment of the workers that create those objects |
| Enterprise | Commands | In a Core+ worker kind's `WorkerKind.<kind>.jsPlugins` directory: the package under `<dir>/<name>/`, and an entry in `<dir>/manifest.json`. Restart the web API server to serve it |

On Enterprise, an object view comes from the worker that holds the object, so
installing it in the web app alone isn't enough. Commands come from the
cluster, so a package installed only in a worker's Python environment adds no
commands.
