# TypeScript plugins

Plugins add commands to `dh`. They're provided by your Deephaven server, so
what `dh` can do matches the server it's connected to. A plugin can add:

- **Object views:** ways to look at a kind of object, as `dh object`
  subcommands. `deephaven.ui` adds `dh object ui` for elements and
  `dh object ui-dashboard` for dashboards.
- **Commands:** new top-level nouns, built on the Deephaven JS API.

There's nothing to install in `dh`: it finds plugins on the server and keeps
them up to date. How it works is in
[TypeScript plugins architecture](PLUGINS_TS_ARCHITECTURE.md); writing one is
in [Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md).

## Looking at objects

`dh object` lists the current console's objects, each with the subcommand that
displays it, or its type when none does:

```text
$ dh object
my_tbl:table
my_el:ui
my_dash:ui-dashboard
my_fig:deephaven.plot.express.DeephavenFigure
```

`ui` and `ui-dashboard` come from the `deephaven.ui` plugin. With `-o json`,
each object has `name`, `type` and `command` (`null` when nothing displays it).

### An object view: `dh object ui-dashboard`

```text
$ dh object ui-dashboard my_dash
[dashboard]
  [row]
    [panel] "Trades"
      [table:0] 150 rows, 7 columns
    [stack]
      [panel] "Prices" [active]
        [table:1] 3 rows, 3 columns
      [panel] "Chart"
        [deephaven.plot.express.DeephavenFigure:2]
  [panel] "Controls"
    [picker] "Symbol" selected="AAPL" (12 options)
    [button] "Refresh"

Inspect a nested object: `dh object <type> my_dash --ref <n>`
```

For example, the "Prices" table and the figure. `dh object detail` finds the
subcommand for the type itself, so it shows the table without naming `table`:

```text
$ dh object table my_dash --ref 1
Symbol  Price   Change
AAPL    189.42  +1.20
MSFT    411.10  -0.35
GOOG    176.85  +0.60

$ dh object detail my_dash --ref 1
type: Table

Symbol  Price   Change
AAPL    189.42  +1.20
MSFT    411.10  -0.35
GOOG    176.85  +0.60

More options: `dh object table --help`

$ dh object detail my_dash --ref 2
type: deephaven.plot.express.DeephavenFigure
```

`dh object ui` shows an element the same way, with the element at the top:

```text
$ dh object ui my_el
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [text] "Last refreshed 09:30"
  [table:0] 20 rows, 3 columns

Inspect a nested object: `dh object <type> my_el --ref <n>`
```

- The tree shows panels, layout and controls in their starting state. Each run
  opens the object fresh; you can't click or type into it.
- **Nested objects are numbered** (`[table:0]`), since they usually have no
  name. Each is labeled as `dh object` would list it: its subcommand, or its
  type when none, as for the figure.
- The hint appears when there are nested objects.
- With `-o json`, the tree is nested objects.

### Nested objects: `--ref`

Every `dh object` subcommand takes `--ref <n>` to act on a nested object, with
all its usual options:

```text
$ dh object table my_dash --ref 0 --sort Price --limit 5
```

Use the subcommand the label names. For an object labeled with its type, use
`dh object detail`.

- Numbers come from the object's first render, and can change if its code
  changes.
- Refs reach one level, not objects inside nested objects.

### Any object: `dh object detail`

`dh object detail <name> [--ref <n>]` shows what `dh` knows about an object:
its type, then its subcommand's output with default options:

```text
$ dh object detail my_el
type: deephaven.ui.Element

[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [text] "Last refreshed 09:30"
  [table:0] 20 rows, 3 columns

Inspect a nested object: `dh object <type> my_el --ref <n>`
```

- If the subcommand has options, a hint at the end says where to find them,
  as for the table above.
- If one of its options is required, the subcommand isn't run, and the hint
  is ``Needs options: `dh object <type> --help` ``.
- If nothing displays the type, only the type is shown, as for the figure
  above. This is how `--ref` reaches such objects.

With `-o json`, it returns `type`, `command` and `output`: the subcommand's
`-o json` result, or `null` if it didn't run.

## Plugin commands

A plugin's commands appear in `dh --help` and `dh agents` like built-in ones:

```text
$ dh dbserver
NAME       HOST            PORT  TYPE        CLASS
query-1    dh-query-1      8084  DISPATCHER  Query
merge-1    dh-merge-1      8084  DISPATCHER  Merge
all-query                        GROUP       Query
```

They run as you, with your profile's sign-in, and can do what you could do in
the web UI. They can't read your files, other profiles or saved credentials. A
command made for one kind of server fails with `usage` on a profile of the
other kind, for example `dbserver needs an Enterprise profile`.

## Managing plugins

| Command | Purpose |
| --- | --- |
| `dh plugin` | List the plugins `dh` knows about, by where they come from |
| `dh plugin sync` | Fetch the server's plugins now, and the current console's |

```text
$ dh plugin
https://dhe.example.com:8000/iriside/js-plugins/ (commands)
  @deephaven/js-plugin-ui@0.43.1     no commands
https://dhe.example.com:8000/iriside/worker-kind/DeephavenCommunity/plugins/ (commands)
  @example/dh-dbserver@1.2.0         commands: dbserver
console k7m2qd: https://dhe.example.com:8000/worker/w1/js-plugins/ (object views)
  @deephaven/js-plugin-ui@0.44.0     object views: ui, ui-dashboard
  @example/dh-dbserver@1.2.0         no object views
  @example/js-plugin-heatmap@0.3.0   not used: needs dh >=3.4.0
```

- **Sources:** commands come from the server, and object views from the
  current console's worker. On Community the server is both. A package can
  appear under several sources.
- **Unusable plugins** stay listed with the reason, such as
  `needs dh <range>` or `conflicts with <package>`.
- Only packages with a CLI side are listed.
- **Updates:** after other commands, `dh` checks the server in the background
  every `DH_PLUGIN_REFRESH` hours, so commands never wait. `dh object` checks
  the console's worker before it runs. `dh auth login` and `dh plugin sync`
  check right away.

## Errors

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `usage` | Unknown `dh object` subcommand, a `--ref` to an object the subcommand doesn't handle, or a command for the other kind of server | Follow the hint |
| 2 | `plugin_invalid` | The plugin's files are malformed or don't match its spec | Tell the plugin's author |
| 2 | `plugin_unavailable` | The plugin's files are gone from the cache or the server | `dh plugin sync` |
| 2 | `not_found` | A plugin reported something missing, such as a `--ref` number | — |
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
