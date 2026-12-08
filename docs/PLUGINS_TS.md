# TypeScript Plugins

Plugins add `dh object` views and resolvers, documented in
[Object plugins](OBJECTS.md#object-plugins).

A plugin is built into `dh` (`table` and `ui`) or bundled in a Deephaven web
plugin. The `ui` plugin starts built in; the plan is to bundle it with the
existing `deephaven.ui` web plugin. Installing the web plugin on a worker
provides it, and `dh` fetches it from the worker that holds the object, so
what `dh` can show matches the server, and there's nothing to install in `dh`
itself.

Plugins run in a sandbox. They can use the Deephaven JS API on the object
they're given, signed in with your profile and limited to its permissions.
They can't reach your file system, other profiles or saved credentials.

How plugins are defined, packaged and sandboxed is documented in
[TypeScript plugins design](PLUGINS_TS_DESIGN.md).

## Managing plugins

| Command | Purpose |
| --- | --- |
| `dh plugin` | List plugins and where they come from |
| `dh plugin sync` | Fetch plugins from the current console's worker now |

```text
$ dh plugin
table                             built-in  type: Table                   view: table
ui                                built-in  type: deephaven.ui.Element    view: ui            locator: yes
ui                                built-in  type: deephaven.ui.Dashboard  view: ui-dashboard  locator: yes
@example/js-plugin-heatmap@0.3.0  console   unsupported
    Needs dh >=3.4.0; this is 3.2.1.
@example/js-plugin-tables@1.0.0   console   conflict
    Defines view table, which the built-in table plugin also defines.
```

Each line is one object type a package's views show, after the package and
its source, with the view and whether it has a resolver for
[locators](OBJECTS.md#object-ids). A package that can't be used has one line
with its state instead, and the reason below it. Columns are padded to their
longest value. Order: `built-in`, `local`, `console`; by name within each.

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
    "state": "ok",
    "detail": null
  },
  {
    "name": "@example/js-plugin-heatmap",
    "version": "0.3.0",
    "source": "console",
    "url": "https://dhe.example.com:8000/worker/w1/js-plugins/",
    "types": [],
    "state": "unsupported",
    "detail": "Needs dh >=3.4.0; this is 3.2.1."
  }
]
```

- **Sources:** `built-in` plugins ship with `dh`; `console` plugins come from
  the current console's worker; `local` ones from `DH_PLUGIN_PACKAGES`.
- **Unusable packages** stay listed, with the reason below, and add nothing:
  - **`unsupported`:** it needs a different `dh` version.
  - **`conflict`:** it defines a view name that another plugin also defines,
    and the reason names which. A built-in plugin keeps it; between two
    others, neither package is used. To use it, remove the other plugin from
    the worker.
- **Updates:** `dh object` checks the console's worker before it runs, so it
  always uses the worker's current version.

Only packages with a CLI side are listed.

`dh plugin sync` prints one line per source, then exits with the first
failure's code (`server_unreachable` for network and TLS failures):

```text
$ dh plugin sync
https://dhe.example.com:8000/worker/w1/js-plugins/: 2 CLI plugins (1 added, 0 changed, 0 removed)
```

A failed source is `<url>: failed: <reason>`. With `-o json`:
`[{ "url", "plugins": <n>, "added": [...], "changed": [...], "removed": [...], "error": null | { "code", "message" } }]`.

## Errors

Errors from plugins. Errors from `dh object` itself, such as an unknown view
or locator, are documented in [Objects](OBJECTS.md#errors).

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `plugin_invalid` | The plugin's files are malformed or don't match its spec | Tell the plugin's author |
| 2 | `plugin_unavailable` | The plugin's files are gone from the cache or the worker | `dh plugin sync` |
| 2 | `not_found` | A plugin reported something missing | — |
| 2 | `conflict` | A plugin reported a conflicting state | — |
| 4 | `permission_denied` | A plugin reported that you aren't allowed | — |
| 6 | `plugin_failed` | The plugin's code failed; the message is the plugin's | Rerun with `DH_DEBUG=1` for its stack |

A plugin that reaches for something it isn't allowed fails with
`plugin_failed` and a message naming it, for example
`Table.setTotalsConfig is not available to plugins`.

## Environment variables

| Variable | Effect |
| --- | --- |
| `DH_PLUGIN_PACKAGES` | Local plugin package directories, separated by `:` (`;` on Windows), used instead of the worker's same-named packages; for plugin authors |
| `DH_DEBUG=1` | Show plugin stacks |
