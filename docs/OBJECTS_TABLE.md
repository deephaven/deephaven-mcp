# Tables

> Stub. `table`'s options aren't designed yet.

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

## Options

To be designed. Candidates:

- Rows: filter, sort, limit or viewport, reverse, distinct.
- Columns: select, column limit, column types, custom columns.
- Schema only, with no rows.
- Formatting and time zone (default: the user's).
- Totals and column statistics.
- Download to a file.
- Adding rows.

Tables can be long and wide, with thousands of columns, so the defaults have
to limit both.
