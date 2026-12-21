# Table Objects

The built-in `table` [object plugin](OBJECTS.md#object-plugins) provides a
view for the `Table` type, and no object resolver:

| Type | View | Locator |
| --- | --- | --- |
| `Table` | `table` | no |

```text
$ dh object table my_tbl
Symbol,Price,Change
AAPL,189.42,1.2
MSFT,411.1,-0.35
GOOG,176.85,0.6

Returned 3 of 3 rows.
```

`table` prints CSV: a header line, then one line per row. A blank line
follows, then how many rows were shown. A table reached by locator, such as one
in a dashboard, is shown the same way: `dh object table my_dash/ui-dashboard:1`.

## Limits

`table` shows at most 20 rows and 20 columns, the default
[preview](COLLECTIONS.md#item-selection) of collection shaping. A table with
more rows or columns shows its first 10 and last 10. When rows are omitted, a
last line gives the ranges of rows shown, zero-based and end-exclusive:

```text
$ dh object table prices
Seq,Price
0,100
1,100.25
2,100.5
3,100.75
4,101
5,101.25
6,101.5
7,101.75
8,102
9,102.25
990,347.5
991,347.75
992,348
993,348.25
994,348.5
995,348.75
996,349
997,349.25
998,349.5
999,349.75

Returned 20 of 1000 rows.
Item ranges: [0,10), [990,1000).
```

With columns omitted, the count line ends with them, such as
`Returned 20 of 1000 rows; 20 of 42 columns shown.`

Options to choose rows and columns are coming in a separate table design,
built on [collection shaping](COLLECTIONS.md).

## Values

Cells appear the same way in text and in [JSON](#json), except that text
quotes a string only when CSV needs it: for a comma or quote, an empty string,
or the string `null`. Text also writes control characters as escapes, such as
`\n`, and cuts a cell longer than 40 characters to 39 and `…`, with a last
line saying cells were cut. By column type:

| Column type | Shown as | Example |
| --- | --- | --- |
| Numbers | A number, without trailing zeros | `100.5` |
| `long` beyond ±2^53 | A string, so no digits are lost | `"9007199254740993"` |
| `BigDecimal`, `BigInteger` | A string, so no digits are lost | `"1.25"` |
| `Instant`, `ZonedDateTime` | An ISO-8601 UTC string, with fractional seconds only as needed | `"2024-01-02T03:04:05.123Z"` |
| `LocalDate`, `LocalTime`, arrays | The server's text | `"2024-01-02"` |
| `char` | A one-character string | `"c"` |
| `NaN`, `Infinity`, `-Infinity` | A string | `"NaN"` |
| Null | `null` | `null` |

## Options

| Option | Effect |
| --- | --- |
| `--reverse` | Show rows from last to first |
| `--truncate <n>` | Cut each text cell to N characters; default 40, or 0 for no limit |

`--reverse` applies before the row limit, so on a table over it, the first
rows shown are the table's last 10, last first.

```text
$ dh object table my_tbl --reverse
Symbol,Price,Change
GOOG,176.85,0.6
MSFT,411.1,-0.35
AAPL,189.42,1.2

Returned 3 of 3 rows.
```

## JSON

With `-o json`, `table` prints one JSON line in the
[collection](COLLECTIONS.md#json-collections) shape, with each row an item and
each column a field, plus `columns`. Shown here formatted for `my_tbl`:

```json
{
  "columns": [
    { "name": "Symbol", "type": "java.lang.String" },
    { "name": "Price", "type": "double" },
    { "name": "Change", "type": "double" }
  ],
  "items": [
    { "Symbol": "AAPL", "Price": 189.42, "Change": 1.2 },
    { "Symbol": "MSFT", "Price": 411.1, "Change": -0.35 },
    { "Symbol": "GOOG", "Price": 176.85, "Change": 0.6 }
  ],
  "item_ranges": [{ "start": 0, "end": 3 }],
  "total_items": 3,
  "omitted_items": 0,
  "total_fields": 3,
  "omitted_fields": 0,
  "is_complete": true
}
```

| Field | Meaning |
| --- | --- |
| `columns` | Each column shown, by name and type, in order |
| `items` | Each row shown, as an object keyed by column name |
| `item_ranges` | Which rows `items` holds, as zero-based, end-exclusive ranges, in order. `--reverse` counts from the last row |
| `total_items`, `omitted_items` | The table's row count, and how many rows aren't in `items` |
| `total_fields`, `omitted_fields` | The table's column count, and how many columns aren't in `columns` |
| `is_complete` | `true` when no rows or columns are omitted |

For `prices` above, `item_ranges` is
`[{ "start": 0, "end": 10 }, { "start": 990, "end": 1000 }]`.
