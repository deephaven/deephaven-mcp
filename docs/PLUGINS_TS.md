# TypeScript plugins

Plugins add commands to `dh`. There are two kinds:

- **Object plugins** add ways to look at objects (see [Objects](OBJECTS.md)),
  with:
  - **Views:** `dh object` subcommands that show objects of some types. For
    example, the `table` plugin adds `dh object table`, and the `ui` plugin
    adds `dh object ui` and `dh object ui-dashboard`.
  - **Resolvers,** optionally, one per view: turn a locator the view showed
    into an object the plugin provides. For example, in
    `my_dash/ui-dashboard:1`, `my_dash` is a dashboard, `ui-dashboard` is the
    `ui` plugin's view that showed it, and `1` is a locator from that view's
    output. The view's resolver turns `1` into a table in the dashboard.

  An object plugin can be built into the CLI (e.g. `dh object table`) or
  bundled as part of a web plugin. The initial implementation of the `ui`
  plugin will be built into the CLI, but the plan is to bundle it with the
  existing `deephaven.ui` plugin.
- **Command plugins** add top-level commands, such as `dh dbserver` below.
  They're always bundled with a web plugin.

A bundled plugin is in the same package as a Deephaven web plugin. Installing
the web plugin on a server provides it, and `dh` fetches it from there, so
what `dh` can do matches the server it's connected to, and there's nothing to
install in `dh` itself.

Plugins run in a sandbox. They can use the Deephaven JS APIs, signed in with
your profile and limited to its permissions:

- **Enterprise:** the Enterprise JS API for the cluster, and the Core JS API
  for its Core+ workers.
- **Community:** the Core JS API.

They can't reach your file system, other profiles or saved credentials.

How plugins work is in
[TypeScript plugins architecture](PLUGINS_TS_ARCHITECTURE.md); writing one is
in [Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md).

## Command plugins

`@example/dh-dbserver`, the example in
[Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md#the-shape-of-a-plugin),
adds `dh dbserver`, which lists an Enterprise server's query and merge
servers:

```text
$ dh dbserver
NAME       HOST            PORT  TYPE        CLASS
query-1    dh-query-1      8084  DISPATCHER  Query
merge-1    dh-merge-1      8084  DISPATCHER  Merge
all-query                        GROUP       Query
```

- **Like built-in commands,** they're listed in `dh --help` and `dh agents`.
- **Made for Enterprise, Community or both.** Run on an unsupported profile,
  a command fails with `usage`, for example
  `dbserver needs an Enterprise profile`.

## Managing plugins

| Command | Purpose |
| --- | --- |
| `dh plugin` | List plugins and where they come from |
| `dh plugin sync` | Fetch command plugins from the server, and object plugins from the current console's worker, now |

```text
$ dh plugin
table                             built-in  type: Table                   view: table
ui                                built-in  type: deephaven.ui.Element    view: ui            locator: yes
ui                                built-in  type: deephaven.ui.Dashboard  view: ui-dashboard  locator: yes
@example/dh-dbserver@1.2.0        server    command: dbserver
@example/js-plugin-heatmap@0.3.0  console   unsupported
    Needs dh 3.4.0 or later; this is 3.2.1.
@example/js-plugin-tables@1.0.0   console   conflict
    Defines view table, which the built-in table plugin also defines.
```

Each line is one thing a package adds, after the package and its source: an
object type with its view and whether that view has a resolver for
[locators](OBJECTS.md#object-ids), or a command. A package that can't be used
has one line with its state instead, and the reason below it.

With `-o json`, it prints one JSON line with an entry per package, shown here
formatted for two of them. `url` is the source's, `null` when built in:

```json
[
  {
    "name": "ui",
    "version": null,
    "source": "built-in",
    "url": null,
    "types": [
      { "type": "deephaven.ui.Element", "view": "ui", "locator": true },
      { "type": "deephaven.ui.Dashboard", "view": "ui-dashboard", "locator": true }
    ],
    "commands": [],
    "state": "ok",
    "detail": null
  },
  {
    "name": "@example/js-plugin-heatmap",
    "version": "0.3.0",
    "source": "console",
    "url": "https://dhe.example.com:8000/worker/w1/js-plugins/",
    "types": [],
    "commands": [],
    "state": "unsupported",
    "detail": "Needs dh 3.4.0 or later; this is 3.2.1."
  }
]
```

- **Sources:** `built-in` plugins ship with `dh`. Command plugins come from
  the `server`, and object plugins from the current `console`'s worker. On
  Community the server is the worker, so a package can be listed under both.
- **Unusable packages** stay listed on one line, with the reason below, and
  add nothing:
  - **`unsupported`:** it needs a different `dh` version.
  - **`conflict`:** it defines a view name or a command that another plugin
    also defines, and the reason names which. A built-in plugin keeps it;
    between two others, neither package is used. To use it, remove the other
    plugin from the server.
- **Updates:** `dh` checks the server in the background every
  `DH_PLUGIN_REFRESH` hours, after other commands, so they never wait.
  `dh object` checks the console's worker before it runs. `dh auth login` and
  `dh plugin sync` check right away.

Only packages with a CLI side are listed.

## Errors

Errors from plugins. Errors from `dh object` itself, such as an unknown view
or locator, are in [Objects](OBJECTS.md#errors).

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `usage` | A command for the other kind of server | Use a profile of that kind |
| 2 | `plugin_invalid` | The plugin's files are malformed or don't match its spec | Tell the plugin's author |
| 2 | `plugin_unavailable` | The plugin's files are gone from the cache or the server | `dh plugin sync` |
| 2 | `not_found` | A plugin reported something missing | — |
| 2 | `conflict` | A plugin reported a conflicting state | — |
| 4 | `permission_denied` | A plugin reported that you aren't allowed | — |
| 6 | `plugin_failed` | The plugin's code failed; the message is the plugin's | Rerun with `DH_DEBUG=1` for its stack |

A plugin that reaches for something it isn't allowed, such as a credential,
fails with `plugin_failed` and a message naming it, for example
`EnterpriseClient.createAuthToken is not available to plugins`.

## Environment variables

| Variable | Effect |
| --- | --- |
| `DH_PLUGIN_REFRESH` | Hours between background checks (default 24); `0` after every command; `off` never |
| `DH_PLUGIN_PACKAGES` | Local plugin packages to use instead of the server's, for plugin authors (see [Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md#testing-locally)) |
| `DH_DEBUG=1` | Show plugin stacks and background check failures |
