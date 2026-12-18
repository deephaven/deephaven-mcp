# Plugins

Plugins add to what `dh` can do. There are two kinds:

- **TypeScript plugins** add `dh object` views and resolvers. They're built
  into `dh` or come from a Core worker, documented in
  [TypeScript Plugins](PLUGINS_TS.md).
- **Shell plugins** (coming) will add commands that run tools on the same
  machine as `dh`. Their docs are being designed separately.

## Managing plugins

| Command | Purpose |
| --- | --- |
| `dh plugin` | List plugins and where they come from |
| `dh plugin sync` | Fetch plugins from the current console's worker now |

```text
$ dh plugin
| Package                          | Source   | State       | Type                   | View         | Locator |
| -------------------------------- | -------- | ----------- | ---------------------- | ------------ | ------- |
| table                            | built-in | ok          | Table                  | table        | no      |
| ui                               | built-in | ok          | deephaven.ui.Element   | ui           | yes     |
| ui                               | built-in | ok          | deephaven.ui.Dashboard | ui-dashboard | yes     |
| @example/js-plugin-heatmap@0.3.0 | console  | unsupported |                        |              |         |
| @example/js-plugin-tables@1.0.0  | console  | conflict    |                        |              |         |

@example/js-plugin-heatmap@0.3.0: ignored. Needs dh >=3.4.0; this is 3.2.1.
@example/js-plugin-tables@1.0.0: ignored. The built-in table plugin already defines a view named "table".
```

Each row is one object type a package's views show, with the view and
whether it has a resolver for [locators](OBJECTS.md#object-ids). A package
that can't be used has one row with its state, and a line below the table:
`<package>: ignored. <reason>`. Order: `built-in`, `local`, `console`; by
name within each.

With `-o json`, it prints one JSON line with an `items` entry per package,
shown here formatted for two of them. `url` is the source's, `null` when built
in:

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
      "state": "ok",
      "reason": null
    },
    {
      "name": "@example/js-plugin-heatmap",
      "version": "0.3.0",
      "source": "console",
      "url": "https://dhe.example.com:8000/worker/w1/js-plugins/",
      "types": [],
      "state": "unsupported",
      "reason": "Needs dh >=3.4.0; this is 3.2.1."
    }
  ]
}
```

- **Sources:** `built-in` plugins ship with `dh`; `console` plugins come from
  the current console's worker; `local` ones from `DH_CLI_PLUGIN_PACKAGES`.
- **Unusable packages** stay listed, with the reason below the table, and add
  nothing:
  - **`unsupported`:** it needs a different `dh` version.
  - **`unavailable`:** the worker lists it but doesn't serve its files.
  - **`conflict`:** it defines a view name that another plugin also defines,
    and the reason names which. A built-in plugin takes priority; between two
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
`{ "items": [{ "url", "plugins": <n>, "added": [...], "changed": [...], "removed": [...], "error": null | { "code", "message" } }] }`.
