# Objects

`dh object` shows the objects in a console. Every object has a name and a
type; how `dh` shows one beyond that comes from **object plugins**. `table`
is built into `dh`; others come from the server (see
[TypeScript plugins](PLUGINS_TS.md)). An object no plugin shows is still
listed, with its type.

## Commands

| Command | Purpose |
| --- | --- |
| `dh object` | List the console's objects, each with the view that shows it |
| `dh object <view> <object-id>` | Show an object with that view and its options |
| `dh object detail <object-id>` | Show any object's type, then what its view shows |

Every subcommand takes `--console` to choose the console, as `dh exec` does,
and `-o json`. `dh console object` is the same command.

## Listing

```text
$ dh object
my_tbl:table
my_el:ui
my_dash:ui-dashboard
my_fig:deephaven.plot.express.DeephavenFigure
```

Each object is listed with the view that shows it, or its type when
none does, as for `my_fig`.

With `-o json`, it prints one JSON line, shown here formatted:

```json
[
  { "name": "my_tbl", "type": "Table", "view": "table" },
  { "name": "my_el", "type": "deephaven.ui.Element", "view": "ui" },
  { "name": "my_dash", "type": "deephaven.ui.Dashboard", "view": "ui-dashboard" },
  { "name": "my_fig", "type": "deephaven.plot.express.DeephavenFigure", "view": null }
]
```

## Viewing an object

`dh object <view> <object-id>` shows a "view" of an object. Every view comes
from an [object plugin](#object-plugins), for the object types it handles. For
example, `table` comes from the built-in `table` plugin, and `ui` from the
`ui` plugin (initially built-in but later to be bundled with the `deephaven.ui`
plugin). Each view has its own options.

The simplest [object id](#object-ids) is the object's name:

```text
$ dh object table my_tbl --sort Price
Symbol  Price   Change
GOOG    176.85  +0.60
AAPL    189.42  +1.20
MSFT    411.10  -0.35

$ dh object ui my_el
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [text] "Last refreshed 09:30"
```

## Any object: `dh object detail`

`dh object detail <object-id>` shows what `dh` knows about an object: its type,
then its view's output with no options. It takes the view's options too:

```text
$ dh object detail my_tbl --sort Price
type: Table

Symbol  Price   Change
GOOG    176.85  +0.60
AAPL    189.42  +1.20
MSFT    411.10  -0.35

More options: `dh object table --help`

$ dh object detail my_fig
type: deephaven.plot.express.DeephavenFigure
```

- If the view has options, the hint at the end says where to find them.
- If one of its options is required, the view isn't run, and the hint
  is ``Needs options: `dh object <view> --help` ``.
- If no view shows the type, only the type is shown, as for the figure.

With `-o json`, it returns `type`, `view` and `output`: the view's
`-o json` result, or `null` if it didn't run. For `my_fig`:

```json
{
  "type": "deephaven.plot.express.DeephavenFigure",
  "view": null,
  "output": null
}
```

## Object ids

An object id is one of:

- **`<name>`:** the console object with that name, such as `my_dash`.
- **`<name>/<locator>`:** an object for an object resolver plugin to find.

Given an id, `dh` resolves the object to view:

- Find the named object matching `<name>`. Error if not found.
- If the id has no `<locator>`, we have the named object and are done.
- If the id has a `<locator>`, look for the object resolver plugin for the
  named object's type. If there is one, pass it the named object and the
  `<locator>`; what it returns is the resolved object. Error if there's no
  plugin or it resolves nothing.

The `<locator>` format is defined by each object resolver plugin. An object
view can surface locators as part of displaying the named object. For example,
the `ui` plugin's views show dashboard objects as
`[<view-or-type>:<locator>]`, where `<view-or-type>` is what `dh object` would
list for that object. The table labeled `[table:1]` would have a
`<name>/<locator>` id of `my_dash/1`. Locators are as the object is when
opened: each run opens it fresh, and a plugin's locators can change when the
object's code changes.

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
    [ui:3]

Open one: `dh object detail my_dash/<locator>`
```

A `<name>/<locator>` id works anywhere a name does:

```text
$ dh object table my_dash/1 --sort Price
Symbol  Price   Change
GOOG    176.85  +0.60
AAPL    189.42  +1.20
MSFT    411.10  -0.35

$ dh object ui my_dash/3
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [button] "Refresh"
  [table:0] 3 rows, 2 columns

Open one: `dh object detail my_dash/3/<locator>`

$ dh object detail my_dash/2
type: deephaven.plot.express.DeephavenFigure
```

## Object plugins

An object plugin can provide either or both of:

- **An object view:** a `dh object` subcommand for some object types, such as
  `ui` for `deephaven.ui.Element`. Each type has at most one view.
- **An object resolver:** for some object types, turns a locator into an
  object the plugin provides. Each type has at most one resolver.

`dh` picks both by type (see [Object ids](#object-ids)), so a dashboard's
resolver finds a table and `table` shows it, and neither knows about the
other. A resolved object is the same kind of object as a named one: a table
is a table, and a figure is a figure.

| Plugin | Views | Resolver | Comes from |
| --- | --- | --- | --- |
| `table` | `table` for `Table` | — | Built into `dh` |
| `ui` | `ui` for `deephaven.ui.Element`, `ui-dashboard` for `deephaven.ui.Dashboard` | For both types | Built into `dh`, until it's bundled with the `deephaven.ui` plugin |

- **Built-in plugins** load the same way as a server's, and run in the same
  sandbox.
- **Conflicts:** a plugin that claims a type or view name a built-in has
  isn't used at all. If two other plugins claim the same one, neither is
  used. `dh plugin` shows why.
- **Other plugins** come from the worker of the console `dh object` targets.
  Where plugins come from and how to manage them is in
  [TypeScript plugins](PLUGINS_TS.md). Writing one is in
  [Writing a TypeScript plugin](PLUGINS_TS_AUTHORING.md).

What each built-in plugin shows is in [Tables](OBJECTS_TABLE.md) and
[`deephaven.ui` objects](OBJECTS_UI.md).

## Errors

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `usage` | Unknown view; the view doesn't show the object's type; or a locator given for a type with no resolver | Follow the hint |
| 2 | `not_found` | No object with that name, or the resolver has no such locator | `dh object`, or the plugin's output, for what exists |

```text
$ dh object ui my_dash/1
✖ my_dash/1 is Table
  Use `dh object table my_dash/1`.

$ dh object table my_dash/2
✖ my_dash/2 is deephaven.plot.express.DeephavenFigure
  Use `dh object detail my_dash/2`.

$ dh object table my_dash/9
✖ my_dash has no object 9

$ dh object table my_tbl/1
✖ No object resolver for my_tbl (Table)
```

Errors from a plugin's own code are listed in
[TypeScript plugins](PLUGINS_TS.md#errors).
