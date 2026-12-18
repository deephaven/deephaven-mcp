# Objects

`dh object` shows the objects in a console. Every object has a name and a
type; how `dh` shows one beyond that comes from **object plugins**. `table`
is built into `dh`; others come from the console's worker (see
[TypeScript Plugins](PLUGINS_TS.md)). An object no plugin shows is still
listed, with its type.

## Commands

| Command | Purpose |
| --- | --- |
| `dh object` | List the console's objects, each with the views that show it |
| `dh object <view> <object-id>` | Show an object with that view and its options |
| `dh object detail <object-id>` | Show any object's type, then what its view shows or which views to use |

Every subcommand takes `--console` to choose the console, as `dh exec` does,
and `-o json`. `dh console object` is the same command.

## Listing

```text
$ dh object
my_tbl:table
my_el:ui
my_dash:ui-dashboard
my_points:map,scatter
my_fig:deephaven.plot.express.DeephavenFigure
```

Each object is listed with the views that show it, or its type when none
does, as for `my_fig`. A type can have views from several plugins, listed
with commas: here, two hypothetical plugins add `map` and `scatter` views for
an `example.Points` type.

With `-o json`, it prints one JSON line, shown here formatted:

```json
[
  { "name": "my_tbl", "type": "Table", "views": ["table"] },
  { "name": "my_el", "type": "deephaven.ui.Element", "views": ["ui"] },
  { "name": "my_dash", "type": "deephaven.ui.Dashboard", "views": ["ui-dashboard"] },
  { "name": "my_points", "type": "example.Points", "views": ["map", "scatter"] },
  { "name": "my_fig", "type": "deephaven.plot.express.DeephavenFigure", "views": [] }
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
$ dh object table my_tbl --reverse
| Symbol | Price  | Change |
| ------ | ------ | ------ |
| GOOG   | 176.85 | 0.6    |
| MSFT   | 411.1  | -0.35  |
| AAPL   | 189.42 | 1.2    |
Returned 3 of 3 rows.

$ dh object ui my_el
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [text] "Last refreshed 09:30"
```

## Any object: `dh object detail`

`dh object detail <object-id>` shows what `dh` knows about an object: its type,
then, if one view shows it, that view's output with no options. It takes the
view's options too, and checks them once it knows the object's type:

```text
$ dh object detail my_tbl --reverse
type: Table

| Symbol | Price  | Change |
| ------ | ------ | ------ |
| GOOG   | 176.85 | 0.6    |
| MSFT   | 411.1  | -0.35  |
| AAPL   | 189.42 | 1.2    |
Returned 3 of 3 rows.

More options: `dh object table --help`

$ dh object detail my_fig
type: deephaven.plot.express.DeephavenFigure
```

If several views show the type, none is run, and the hint lists them:

```text
$ dh object detail my_points
type: example.Points

Views: `dh object map my_points`, `dh object scatter my_points`
```

The hint at the end is the next command to run:

- **One view that ran:** if it has options,
  ``More options: `dh object <view> --help` ``.
- **One view with a required option:** it isn't run, and the hint is
  ``Needs options: `dh object <view> --help` ``.
- **Several views:** ``Views: `dh object <view> <object-id>`, …``, with
  `` `dh object <view> --help` `` for a view with a required option.
- **No view:** only the type is shown, with no hint.

With `-o json`, it returns `type`, `views` and `output`: the `-o json` result
of the view that ran, which is the only one in `views`, or `null` if none ran.
For `my_points`:

```json
{
  "type": "example.Points",
  "views": ["map", "scatter"],
  "output": null
}
```

## Object ids

An object id is a console object's name, followed by any number of
**segments**:

```text
<name>[/<view>:<locator>]...
```

Like a breadcrumb, each segment records one step from the named object to
the one you want: the view whose output showed the object, and the object's
`<locator>` in that output. For example, `my_dash/ui-dashboard:1` is object
`1` in what `dh object ui-dashboard my_dash` shows.

Given an id, `dh` resolves the object to view:

- Find the named object matching `<name>`. Error if not found.
- For each segment in turn, pass the current object and the `<locator>` to
  the resolver of the segment's `<view>`. What it returns is the next object.
  Error if the view doesn't show the current object's type, has no resolver,
  or resolves nothing.
- The last object is the resolved object.

A locator's format belongs to the plugin whose view showed it, and can't
contain `/`. For example, the `ui` plugin's views show the objects a
dashboard holds as `[<views-or-type>:<locator>]`, where `<views-or-type>` is
what `dh object` would list for that object, and `[map,scatter:4]` is an
`example.Points` with two views (see [Listing](#listing)). The table labeled
`[table:1]` has the id `my_dash/ui-dashboard:1`.

A view's ids start with the id its object was opened by, then the view's
segment: `<opened-id>/<view>:<locator>`. So drilling down builds nested ids:
`ui-dashboard` on `my_dash` shows `my_dash/ui-dashboard:3`, and `ui` on that
shows `my_dash/ui-dashboard:3/ui:0`. There's no need to build ids by hand: a
view's hint shows the start of the id, and its JSON gives each object's full
id. Locators are as the object is when opened: each run opens
it fresh, and a plugin's locators can change when the object's code changes.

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
  [panel] "Points"
    [map,scatter:4]

Open one: `dh object detail my_dash/ui-dashboard:<locator>`
```

An id with segments works anywhere a name does:

```text
$ dh object table my_dash/ui-dashboard:1 --reverse
| Symbol | Price  | Change |
| ------ | ------ | ------ |
| GOOG   | 176.85 | 0.6    |
| MSFT   | 411.1  | -0.35  |
| AAPL   | 189.42 | 1.2    |
Returned 3 of 3 rows.

$ dh object ui my_dash/ui-dashboard:3
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [button] "Refresh"
  [table:0] 3 rows, 2 columns

Open one: `dh object detail my_dash/ui-dashboard:3/ui:<locator>`

$ dh object detail my_dash/ui-dashboard:2
type: deephaven.plot.express.DeephavenFigure
```

## Object plugins

An object plugin provides:

- **Object views:** `dh object` subcommands for some object types, such as
  `ui` for `deephaven.ui.Element`. A type can have views from several
  plugins, each with its own name.
- **Object resolvers,** optionally, one per view: each turns a locator its
  view showed into an object the plugin provides. Only the plugin's own code
  reads its locators.

`dh` picks each segment's resolver by the segment's view (see
[Object ids](#object-ids)), and you pick the view to show the result by
name, so the `ui-dashboard` resolver finds a table and `table` shows it, and
neither knows about the other. A resolved object is the same kind of object
as a named one: a table is a table, and a figure is a figure.

| Plugin | Views | Resolver | Comes from |
| --- | --- | --- | --- |
| `table` | `table` for `Table` | — | Built into `dh` |
| `ui` | `ui` for `deephaven.ui.Element`, `ui-dashboard` for `deephaven.ui.Dashboard` | For both views | Built into `dh`, until it's bundled with the `deephaven.ui` plugin |

- **Built-in plugins** load the same way as a server's, and run in the same
  sandbox.
- **Conflicts:** a plugin that defines a view name a built-in also defines
  isn't used at all. If two other plugins define the same view name, neither
  is used. `dh plugin` shows why. Views of the same type with different names
  don't conflict.
- **Other plugins** come from the worker of the console `dh object` targets.
  Where plugins come from is documented in
  [TypeScript Plugins](PLUGINS_TS.md), and how to list them in
  [Plugins](PLUGINS.md#managing-plugins). How one is defined is documented in
  [TypeScript plugins design](PLUGINS_TS_DESIGN.md).

What each built-in plugin shows is documented in
[Table Objects](OBJECTS_TABLE.md) and [Deephaven UI Objects](OBJECTS_UI.md).

## Errors

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `usage` | Unknown view; the view doesn't show the object's type; a segment isn't `<view>:<locator>`, or its view has no resolver | Follow the hint |
| 2 | `not_found` | No object with that name, or the resolver has no such locator | `dh object`, or the view's output, for what exists |

```text
$ dh object table my_tbl2
✖ No object my_tbl2
  Run `dh object` to list objects.

$ dh object heatmap my_tbl
✖ No dh object view heatmap
  Views: `table`, `ui`, `ui-dashboard`

$ dh object ui my_dash/ui-dashboard:1
✖ my_dash/ui-dashboard:1 is Table
  Use `dh object table my_dash/ui-dashboard:1`.

$ dh object table my_dash/ui-dashboard:2
✖ my_dash/ui-dashboard:2 is deephaven.plot.express.DeephavenFigure
  Use `dh object detail my_dash/ui-dashboard:2`.

$ dh object table my_dash/ui-dashboard:9
✖ my_dash has no object 9

$ dh object table my_dash/ui:1
✖ my_dash is deephaven.ui.Dashboard, which ui doesn't show
  Use `my_dash/ui-dashboard:1`.

$ dh object table my_tbl/table:1
✖ The table view has no resolver

$ dh object table my_dash/1
✖ Segment `1` isn't `<view>:<locator>`
```

Errors from a plugin's own code are listed in
[TypeScript Plugins](PLUGINS_TS.md#errors).
