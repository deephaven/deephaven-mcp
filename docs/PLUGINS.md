# Plugins

Plugins add to what `dh` can do. There are two kinds:

- **TypeScript plugins** add `dh object` views and resolvers. They're built
  into `dh` or come from a Core worker, documented in
  [TypeScript Plugins](PLUGINS_TS.md).
- **Shell plugins** add commands that run tools on the same machine as `dh`,
  documented in [Shell Plugins](PLUGINS_SHELL.md).

## Managing plugins

| Command | Purpose |
| --- | --- |
| `dh plugin` | List plugins and where they come from |
| `dh plugin sync` | Fetch plugins from the current console's worker now |

```text
$ dh plugin
| Plugin                           | Source   | State       | Type                   | View         | Locator | Commands        |
| table                            | built-in | ok          | Table                  | table        | no      |                 |
| ui                               | built-in | ok          | deephaven.ui.Element   | ui           | yes     |                 |
| ui                               | built-in | ok          | deephaven.ui.Dashboard | ui-dashboard | yes     |                 |
| @example/js-plugin-heatmap@0.3.0 | console  | unsupported |                        |              |         |                 |
| @example/js-plugin-tables@1.0.0  | console  | conflict    |                        |              |         |                 |
| ctl                              | shell    | ok          |                        |              |         | ctl             |
| deephaven                        | shell    | ok          |                        |              |         | node, etcd, tls |
| iriscat                          | shell    | invalid     |                        |              |         |                 |

@example/js-plugin-heatmap@0.3.0: ignored. Needs dh >=3.4.0; this is 3.2.1.
@example/js-plugin-tables@1.0.0: ignored. The built-in table plugin already defines a view named "table".
iriscat: ignored. tool: must be a path inside the install, such as bin/deephaven
```

Each row is one object type a plugin's views show, with the view and
whether it has a resolver for [locators](OBJECTS.md#object-ids). A shell
plugin has one row, with the top-level commands it adds. A plugin that can't
be used has one row with its state, and a line below the table:
`<plugin>: ignored. <reason>`. Order: `built-in`, `local`, `console`,
`shell`; by name within each.

With `-o json`, it prints one JSON line with an `items` entry per plugin,
shown here formatted for three of them. `url` is the source's, `null` when
built in, and the spec file for a shell plugin. `types` lists the object types
a plugin's views show, and `commands` the top-level commands it adds:

```json
{
  "items": [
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
      "reason": null
    },
    {
      "name": "@example/js-plugin-heatmap",
      "version": "0.3.0",
      "source": "console",
      "url": "https://dhe.example.com:8000/worker/w1/js-plugins/",
      "types": [],
      "commands": [],
      "state": "unsupported",
      "reason": "Needs dh >=3.4.0; this is 3.2.1."
    },
    {
      "name": "deephaven",
      "version": null,
      "source": "shell",
      "url": "file:///home/admin/deephaven/current/dh-cli/shell/deephaven.json",
      "types": [],
      "commands": ["node", "etcd", "tls"],
      "state": "ok",
      "reason": null
    }
  ]
}
```

- **Sources:** `built-in` plugins ship with `dh`; `console` plugins come from
  the current console's worker; `local` ones from `DH_CLI_PLUGIN_PACKAGES`;
  `shell` ones from the
  [Deephaven install on this machine](PLUGINS_SHELL.md#where-plugins-come-from).
- **Unusable plugins** stay listed, with the reason below the table, and add
  nothing:
  - **`unsupported`:** it needs a different `dh` version or plugin API.
  - **`unavailable`:** the worker lists it but doesn't serve its files.
  - **`invalid`:** a shell plugin's spec has a problem, named in the reason.
  - **`conflict`:** it defines a view name or command that another plugin
    also defines, and the reason names which. A built-in plugin or command
    takes priority; between two others, neither plugin is used. To use it,
    remove the other plugin.
- **Updates:** `dh object` checks the console's worker before it runs, so it
  always uses the worker's current version. Shell plugins are read from the
  install on every run, so an upgraded install's commands apply at once.

Only TypeScript packages with a CLI side are listed.

`dh plugin sync` prints one line per source, then exits with the first
failure's code (`server_unreachable` for network and TLS failures):

```text
$ dh plugin sync
https://dhe.example.com:8000/worker/w1/js-plugins/: 2 CLI plugins (1 added, 0 changed, 0 removed)
```

A failed source is `<url>: failed: <reason>`. With `-o json`:
`{ "items": [{ "url", "plugins": <n>, "added": [...], "changed": [...], "removed": [...], "error": null | { "code", "message" } }] }`.
