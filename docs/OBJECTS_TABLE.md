# Table Objects

The built-in `table` [object plugin](OBJECTS.md#object-plugins) provides a
view for the `Table` type, and no object resolver:

| Type | View | Locator |
| --- | --- | --- |
| `Table` | `table` | no |

```text
$ dh object table my_tbl
Symbol  Price   Change
AAPL    189.42  +1.20
MSFT    411.10  -0.35
GOOG    176.85  +0.60
```

A table reached by locator, such as one in a dashboard, is shown the same
way: `dh object table my_dash/ui-dashboard:1`.

## Limits

`table` shows at most the first 20 rows and the first 25 columns. Options to
choose rows and columns are coming in a separate table design.

## Options

| Option | Effect |
| --- | --- |
| `--reverse` | Show rows from last to first |

```text
$ dh object table my_tbl --reverse
Symbol  Price   Change
GOOG    176.85  +0.60
MSFT    411.10  -0.35
AAPL    189.42  +1.20
```

## JSON

With `-o json`, `table` prints one JSON line, shown here formatted for
`my_tbl`. `columns` gives each column's name and type, in order, and each row
is an array of values in column order. `--reverse` reverses `rows`.

```json
{
  "columns": [
    { "name": "Symbol", "type": "java.lang.String" },
    { "name": "Price", "type": "double" },
    { "name": "Change", "type": "double" }
  ],
  "rows": [
    ["AAPL", 189.42, 1.2],
    ["MSFT", 411.1, -0.35],
    ["GOOG", 176.85, 0.6]
  ]
}
```
