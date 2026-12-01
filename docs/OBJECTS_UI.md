# `deephaven.ui` objects

> Draft. This page moves to deephaven-plugins when the `ui` plugin is bundled
> with `deephaven.ui`. Until then the plugin is built into `dh`.

The `ui` [object plugin](OBJECTS.md#object-plugins) package provides a view
and an object resolver for the `deephaven.ui` element and dashboard types:

| Type | View | Locator |
| --- | --- | --- |
| `deephaven.ui.Element` | `ui` | yes |
| `deephaven.ui.Dashboard` | `ui-dashboard` | yes |

Each view shows its object as a text tree, and has no options:

```text
$ dh object ui my_el
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [text] "Last refreshed 09:30"
  [table:0] 20 rows, 3 columns

Open one: `dh object detail my_el/<locator>`
```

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

## The tree

Each run opens the object as the web UI does: `dh` sends it `setState` and
shows the first document it sends back. That's what the web UI shows before
anyone clicks or types. You can't interact with it.

Each line is a node, indented two spaces per level:

| Node | Line |
| --- | --- |
| A component, such as `deephaven.ui.components.Flex` | `[flex]`: the last part of its element name, lowercased |
| An HTML element, such as `deephaven.ui.html.div` | `[html.div]` |
| An icon, such as `deephaven.ui.icons.vsBell` | `[icon.vsBell]` |
| An object the element holds: a table, figure or other element | `[<view>:<locator>]`, using its type when no view shows it; a table adds its size |
| Text | The text, quoted |
| Any other element, such as one from another web plugin | `[<element-name>]`, its full element name, with its children |

After the bracket, a node shows what identifies it on screen, when it has it:

- **Its label,** quoted: the `title` prop, else `label`, else its text.
- **`[active]`** on the tab a `stack` shows.
- **`selected="<key>"`** for a picker's selection, and **`(<n> options)`**
  for its items.

Quoted text longer than 120 characters is cut to 119 and `…`.

## Locators

A locator is the number of an object the element or dashboard holds, such as
the `1` in `[table:1]`. Numbers count up from `0` in the order the objects
arrive, as the web UI counts them. Use them in an
[object id](OBJECTS.md#object-ids):

```text
$ dh object table my_dash/1
Symbol  Price   Change
AAPL    189.42  +1.20
MSFT    411.10  -0.35
GOOG    176.85  +0.60
```

An object that's an element has numbered objects of its own. Its locator
adds a number for each level, separated by `/`:

```text
$ dh object ui my_dash/3
[flex]
  [picker] "Symbol" selected="AAPL" (12 options)
  [button] "Refresh"
  [table:0] 3 rows, 2 columns

Open one: `dh object detail my_dash/3/<locator>`

$ dh object detail my_dash/3/0
type: Table

Symbol  Volume
AAPL    51200
MSFT    18400
GOOG    22900

More options: `dh object table --help`
```

- The `Open one` hint appears only when there are objects to open, and
  starts with the id the object was opened by.
- Numbers come from the first document, and can change when the element's code
  changes.

## JSON

With `-o json`, `ui` and `ui-dashboard` print one JSON line, shown here
formatted for `my_el`:

```json
{
  "tree": {
    "element": "deephaven.ui.components.Flex",
    "children": [
      {
        "element": "deephaven.ui.components.Picker",
        "label": "Symbol",
        "selected": "AAPL",
        "options": 12
      },
      {
        "element": "deephaven.ui.components.Text",
        "children": ["Last refreshed 09:30"]
      },
      { "type": "Table", "locator": "0", "view": "table", "rows": 20, "columns": 3 }
    ]
  }
}
```

The tree has three kinds of node:

- **An element** of the document has `element`, its full element name, and
  `label`, `active`, `selected`, `options` and `children` when it has them.
- **An object** the document holds has `type`, `locator` and `view` (`null`
  when no view shows it), and `rows` and `columns` for a table.
- **Text** is a string.

## Errors

| Exit | Code | When | Message |
| --- | --- | --- | --- |
| 2 | `not_found` | No object has that locator | `my_dash has no object 9` |
| 6 | `plugin_failed` | The element's code failed on the server | The server's error |
| 6 | `plugin_failed` | `deephaven.ui` sent a message `dh` doesn't know, such as from a newer version | ``deephaven.ui sent an unknown message `<method>` `` |

An element from another web plugin isn't an error: it's shown by its element
name, as above.
