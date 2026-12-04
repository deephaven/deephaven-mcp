# TypeScript plugins architecture

How `dh` finds, loads and runs TypeScript plugins.

A **TypeScript plugin** adds commands to `dh`. It's either **built in**, shipped
inside `dh` (`table`, and `ui` until it moves to `deephaven.ui`), or
**bundled** inside a Deephaven web plugin's npm package, next to the web
bundle, and served by the same infrastructure that serves web plugins today.
Either way it runs in a sandbox in `dh`, and reaches the server only through
the Deephaven JS API objects `dh` hands it.

Using plugins is covered in [TypeScript plugins](PLUGINS_TS.md) and
[Objects](OBJECTS.md); writing one is in
[Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md). File-system (`shell`)
plugins, which run a cluster's tools, have their own design; see
[Shared with file-system plugins](#shared-with-file-system-plugins).

## At a glance

| A plugin can add | Example | Comes from | Registered |
| --- | --- | --- | --- |
| **Object views**, each optionally with a resolver | `dh object ui my_el` | Built in, or the worker of the console `dh object` targets | When `dh object` runs |
| **Commands**: top-level nouns | `dh dbserver` | The profile's server (see [Sources](#sources)) | Always, from the cache |

- **One package, one plugin.** A package declares its CLI side in
  `package.json` and may add object views, commands, or both.
- **Built-ins load like any other plugin.** They go through the same loader,
  sandbox and allowlist; only their source differs.
- **No server changes.** Discovery reads files every Deephaven server already
  serves for web plugins: `/js-plugins/manifest.json` and each plugin's
  directory. A server with no CLI plugins just has none.
- **One allowlist** says what plugin code may touch in the JS API: a JSON file
  shipped with `dh` (see [The JS API boundary](#the-js-api-boundary)).
- **Startup never connects** for commands; they're registered from a local
  cache. `dh object` connects to its console anyway, so it checks that
  console's worker before parsing.

## Packaging

A web plugin is an npm package. When installed, `npm pack` output is served
whole at `<base>/<package name>/…`, `package.json` included: for plugins in a
Python wheel (`deephaven.ui`'s `_js/`), for Enterprise's packaged set and for
directories an admin installs. The CLI side is two more files in that package:

```text
@deephaven/js-plugin-ui/
  package.json           # "deephaven": { "cli": { "spec": "dist/cli/plugin.json" } }
  dist/index.js          # the web plugin (main)
  dist/cli/plugin.json   # the CLI spec: what the plugin adds, written by the build
  dist/cli/index.js      # the CLI module: one self-contained ES module
```

- **The declaration** is `package.json`'s `deephaven.cli.spec`: the spec's
  path, relative to the package. Nothing else is read from `package.json`.
  The `deephaven` field is the one deephaven-core already anticipates for
  bespoke plugin settings (deephaven-core#4817); `dh` ignores its other keys.
- **The web manifest is unchanged.** It lists only `name`, `version`, `main`
  and `loader`, so `dh` reads each package's own `package.json`.
- **A CLI-only plugin** still has a `main`: a module whose export is an empty
  multi-plugin, `{ name, type: "MultiPlugin", plugins: [] }`. The web UI loads
  every manifest entry's `main`; this one registers nothing. Web UIs before
  `@deephaven/plugin` 1.17.0 (no `MultiPlugin`) log
  `Plugin '<name>' is missing an exported value.` and carry on. No new
  attribute marks such plugins.
- **Core's development registration** (`deephaven.jsPlugins.<name>=<dir>`,
  for web-plugin authors running a local server against their source) serves
  only `main`'s top-level directory, not `package.json`, so `dh` doesn't see
  plugins registered that way. A follow-up asks Core to serve `package.json` in
  that mode too, in line with deephaven-core#4817. Until then, plugin authors
  use `DH_PLUGIN_PACKAGES` (see
  [Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md#testing-locally)).
- **A built-in** is the same spec and module, built with `dh` and embedded in
  its binary.

### The spec

`dist/cli/plugin.json` is written by the build; authors never edit it. Its
exact fields are in the plan. It holds the API version and `dh` range, the
module's path and digest, and for each object view and command its name,
description, arguments, options, output schema and help, and for a view its
types and whether it has a resolver, so `dh` can build help, `dh agents` and
argument parsing without loading the module.

## Sources

A **source** is where a plugin comes from. `built-in` is `dh` itself. Every
other source is a base URL serving a web-plugin manifest. These paths need no
login on any Deephaven server, so `dh` sends no credentials. Requests follow
the existing trust rules: `https:` (or `http:` on loopback), the profile's CA,
and `assertTrusted` on every redirect.

| Role | Community | Enterprise |
| --- | --- | --- |
| Commands | `<server>/js-plugins/` | `<server>/iriside/js-plugins/`, and `<server>/iriside/worker-kind/<kind>/plugins/` for each Core+ worker kind |
| Object plugins | Built in, and `<server>/js-plugins/` | Built in, and `<worker>/js-plugins/` of the targeted console |

- **Object plugins come from the worker that holds the object.** That's where
  plugins installed in the worker's Python environment are served, at the
  version that created the object. On Enterprise, `<worker>` is the console's
  `designated.jsApiUrl` without its trailing `jsapi/dh-core.js`, as the web UI
  derives it. On Community the server is the worker, so one source has both
  roles.
- **Commands come from the cluster,** since they don't need a console.
  Enterprise has two kinds of cluster-wide set. `/iriside/js-plugins/` is the
  web app's packaged set. `/iriside/worker-kind/<kind>/plugins/` serves a
  Core+ worker kind's `WorkerKind.<kind>.jsPlugins` directory, which an admin
  can add plugins to without changing the web app; every worker of that kind
  loads it too. Core+ kinds are those whose `protocols` include `Community`, in
  `getServerConfigValues().workerKinds`, so finding commands on Enterprise
  signs in.
- **Versions are chosen per role.** Among command sources the highest
  `version` (semver) of a package wins, as the web UI resolves worker-kind
  collisions. For object plugins only the built-ins and the console's worker
  count.

### Fetching a source

1. `GET <base>manifest.json`. A `404` means no plugins.
2. For each entry not already cached at that `name` and `version`:
   `GET <base><name>/package.json`. No `deephaven.cli`, or a `404`: not a CLI
   plugin, cached as such for that version.
3. `GET` the spec, then the module; check the module's digest.

A source is cached as its list of `name@version` entries; a package version's
files are cached once and shared by every source serving it.

## Registering

- **Commands** are registered at startup from the active profile's command
  sources' cache, without connecting. `dh plugin sync`, `dh auth login` and a
  periodic background check refresh them. The check runs after other commands
  at most once per `DH_PLUGIN_REFRESH` hours, as a detached `dh plugin sync`
  the command doesn't wait for.
- **Object plugins:** before parsing `dh object` (not `--help`), `dh` resolves
  the target console, fetches its worker's `manifest.json` and any new or
  changed package, and registers the built-ins and that worker's views. So a
  run always uses the worker's current version, with its current options.
  `--help` uses the cache, and fetches only if that console has no cache yet.

### Names and conflicts

View names and command nouns follow the built-in rule (`^[a-z][a-z0-9-]*$`)
and can't be a built-in command's name, such as `dh object detail` or
`dh auth`.

- **What conflicts:** a view name or a noun that another package also
  defines. Views of the same type with different names don't conflict, and
  neither do their resolvers, since each belongs to its view.
- **Who keeps it:** a built-in plugin. Between two others, neither.
- **A conflict disables the whole package,** not just the name. `dh plugin`
  lists it as `conflict`, with a reason naming what both define.

## Object ids and resolvers

A `deephaven.ui` dashboard holds tables and figures that usually have no name
in the console. They reach a client as objects the widget exports, numbered in
the order they arrive (`__dhObid` in the document; `deephaven.ui`'s web client
counts them the same way). Rendering only starts when the client sends
`setState`, so finding object `n` needs the plugin's protocol, not just `dh`.

An [object id](OBJECTS.md#object-ids) is `<name>[/<view>:<locator>]...`, and
`dh` resolves it one segment at a time:

1. Fetch the console object `<name>`.
2. For each segment, check that `<view>` shows the current object's type and
   has a resolver, start that view's plugin (or reuse its runtime), and call
   `resolve(ctx, locator)` with `ctx.object` set to the current object. What
   it returns is the next object.
3. Run the requested view, or `detail`, on the last object.

- **Each resolver handles one segment.** It never sees the rest of the id, so
  nesting works across plugins: a dashboard can hold another plugin's
  element, and that plugin's resolver handles the next segment.
- **Runtimes stay alive** until the command ends. Each resolved object is held
  by the runtime that returned it, along with everything that keeps it open,
  such as the outer widget.
- **`dh` builds every id.** A view gets `ctx.childId(locator)`, which joins
  `ctx.object.id`, `/`, the view's name, `:` and the locator, and rejects an
  empty locator or one containing `/`. A view never builds an id itself.
- **Labels come from `dh`.** `ctx.viewNames(type)` lists the registered views
  for a type, so a label is always what `dh object` would list.
- **Locators are opened fresh.** Each run opens the object again, and
  interaction is out of scope.

## Running a plugin

Each plugin used by a command gets a fresh QuickJS runtime (compiled to
WebAssembly and embedded in `dh`), which loads the module, runs what's called
and is disposed when the command ends.

- **Nothing ambient:** no `process`, `require`, `fetch`, `Bun`, file system,
  network or module loading. The plugin's only capabilities are the `ctx` it is
  given.
- **Limits:** 256 MiB of memory, a 1 MiB stack, at most 100,000 JS API
  objects held per runtime, and no single stretch of synchronous plugin code
  longer than `DH_TIMEOUT`. Waiting on a server call isn't plugin code; Ctrl-C
  cancels as for built-in commands.
- **Teardown:** before disposing a runtime, `dh` removes every listener it
  registered and releases every JS API object it held, then disconnects what
  `ctx` opened.
- **Size:** the engine adds about 0.6 MB to `dh`.

### Starting points

A plugin starts from what `ctx` hands it:

- **Object views and resolvers** get `ctx.object`: the object, fetched by
  `dh`, with its type, id and console name. That's all of the server they can
  reach: no client, connection or console. So `table` and `ui` need nothing
  more, and can't reach anything but the object they were given.
- **Commands** get the server, as one of two kinds:

```ts
interface CoreContext {
  kind: "core";
  dh: CoreApi;
  client(): Promise<AuthenticatedCoreClient>;
  connection(): Promise<dh.IdeConnection>;
}

interface EnterpriseContext {
  kind: "enterprise";
  dh: EnterpriseApi;
  client(): Promise<AuthenticatedEnterpriseClient>;
  core(target?: string | number | QueryInfo): Promise<CoreContext>;
}
```

- **`core(target)`** is a Core+ worker, signed in as `dh console` signs in:
  a persistent query's worker, given its name, its serial or a `QueryInfo` the
  plugin read from the client, or the console's worker with no target. The
  target comes from the plugin's own arguments or from data it read; `dh`
  adds no flag for it. Each `CoreContext` has its own worker's `dh`.
- **`console()`** gives scripting: `runCode`, and the session's objects. A
  command gets it only if it declares `console: true`, which also gives it the
  `--console` option.

Because no client constructor is reachable, a plugin can't open a connection
of its own.

### The JS API boundary

Plugin code uses the ordinary JS API: `table.columns`,
`await table.setViewport(0, 9)`, `widget.addEventListener(...)`. Each object it
holds is a stand-in; `dh` keeps the real one and performs every access.

- **The allowlist** (`src/plugins/allowlist.json`) names each JS API class a
  plugin may hold and the members it may use. Anything else throws
  `<Class>.<member> is not available to plugins`. It fails closed: a new
  upstream member, or a new class, is unavailable until it's added.
- **Values cross by what they are at run time:** primitives and plain data
  as copies; an instance of an allowed class, by `instanceof`, as a stand-in;
  functions the plugin passes, such as listeners, as callbacks. Anything else
  is refused. Promises stay promises, listeners and the functions they return
  work, and JS API errors reach the plugin as exceptions.
- **Credentials are never listed.** Members that hand out or use secrets,
  such as `login`, `relogin`, `createAuthToken`, `getChallengeNonce` and
  refresh tokens, stay off the allowlist whatever else changes.
- **It grows with use.** Each change adds what a plugin needs, reviewed with
  that plugin, and ships in a `dh` release. Nothing a server sends changes it.
- **It can't drift silently:** a test checks every listed member against
  `@deephaven/jsapi-types` and `@deephaven-enterprise/jsapi-types`.

### Trust

Plugin code acts with the user's session, as the web UI's plugins do in the
browser, but only through the allowlisted API: object plugins only on the
object they were given, commands from their starting points. It can't read
files, credentials or other profiles, run processes, or reach any host but
through `dh`. That's what makes it reasonable for `dh` to run code served by a
worker, which whoever controls the worker's Python environment can change.

## Shared with file-system plugins

The two designs are separate but meet in these places; each must keep them
compatible.

| Shared | Rule |
| --- | --- |
| Command names | One namespace: built-ins, TypeScript nouns and `shell` nouns. A clash across kinds is a conflict, as within a kind |
| `dh plugin` | One listing; each line shows its source |
| `dh plugin sync` and the background check | One command and one check refresh every kind |
| Cache | `<config dir>/plugins/ts/` for TypeScript plugins; other kinds use their own subdirectory |
| `dh agents` | Plugin nouns carry `plugin` and `pluginKind` (`ts` or `shell`) |
| Error codes | `plugin_failed`, `plugin_invalid`, `plugin_unavailable` mean the same for every kind |

## Where it lives

| Piece | Where |
| --- | --- |
| Runtime, sandbox, allowlist, discovery, `dh object`, `dh plugin` | This repo, `src/` |
| Built-in `table`, and `ui` until it moves | This repo, `src/plugins/builtin/` |
| `@deephaven/cli-plugin`: `definePlugin`, `ctx` types, the build command | This repo, `packages/cli-plugin/`, published to npm |
| `ui` once it moves | deephaven-plugins, `plugins/ui/src/js` (a second build of the same package) |

No Core or Iris change is needed for object plugins. Command plugins on
Enterprise use the existing `WorkerKind.<kind>.jsPlugins` directories, served
at `/iriside/worker-kind/<kind>/plugins/`. Serving `package.json` under Core's
development registration is a follow-up.
