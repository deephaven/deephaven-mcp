# Collection shaping

Commands that return filterable or arbitrarily large collections use these
options to control filtering, ordering, row selection, fields, and JSON shape.

## Options

| Option | Behavior |
| --- | --- |
| `--filter <expression>` | AIP-160-based filtering over documented scalar fields, with a string `:` extension. |
| `--sort <fields>` | AIP-132-style field ordering, with an additional `asc` suffix. |
| `--reverse` | Reverse the ordered result. |
| `--preview <n\|all>` | Split up to N rows between the first and last rows; default 20 (10 from each end). |
| `--limit <n>` | Return the first N rows. |
| `--tail <n>` | Return the last N rows in their original order. |
| `--viewport <start:end>` | Return a zero-based, end-exclusive Python-style slice. |
| `--fields <paths>` | Select comma-separated field paths in the requested order. |
| `--field-preview <n\|all>` | Display up to N fields split between the first and last; default 20 (10 from each end). |

Every command documents which fields are filterable, sortable, and selectable
and each field's type.

## Filter

String equality is case-sensitive and supports `*` wildcards at the beginning
or end of a quoted string. As an extension to AIP-160, `:` performs a
case-insensitive substring match on a string field:

```text
owner = "user-a@example.com"
status = "Running"
enabled = true
name = "*Feed*"
name : "feed"
```

For a name `PriceFeed`, both name filters above match; `name = "*feed*"` does
not. AIP-160 defines `:` for collection and structured-field "has" operations,
not scalar-string substring matching. If a command supports those field types,
their `:` behavior follows AIP-160: for example, `tags : "feed"` tests for a
matching list element and `metadata : "feed"` tests for a map key. Each
command documents its supported operators and fields.

Boolean and enum-valued fields support equality. The null literal is lowercase
`null`; uppercase `NULL` is not a null literal.

## Sort and reverse

Sorting is case-sensitive. Null values sort first in ascending order. Serial
fields sort numerically. JSON serial values are decimal strings.

Comma-separated fields define sort precedence. Fields sort ascending by
default; append `desc` for descending. Redundant spaces are ignored, and `asc`
is accepted as an extension. Sort ties retain the collection's observed order.
With no sort, the command uses server or source order.

```sh
dh pq --sort 'name,serial'
dh pq --sort 'name asc,serial'
dh pq --sort 'name,serial desc'
dh pq --sort name --reverse
```

## Row selection

Apply operations in this order:

1. Filter
2. Sort
3. Reverse
4. Row selection
5. Project fields

`--preview N` returns all rows when N is at least the match count. Otherwise,
it returns the first `ceil(N/2)` and last `floor(N/2)` rows.

`--limit N` returns the first N rows. `--tail N` returns the last N rows in
their original order. Both select from the filtered, sorted, and reversed
result and keep that order. `--preview all` requests all rows.

Preview, limit, tail, and viewport replace the default preview. They are
exclusive; combining them is invalid.

Limit, tail, and preview accept `0` for no rows.

### Viewport

A viewport is a zero-based, end-exclusive slice:

```sh
dh pq --viewport=10:-10
dh pq --viewport=-10:
dh pq --viewport=:
```

- An omitted start means zero.
- An omitted end means the end of the filtered and sorted result.
- Negative endpoints count from the end.
- Endpoints clip to the result size.
- An empty or reversed interval returns no rows.

## Fields

`--fields` accepts comma-separated paths and preserves requested order:

```sh
dh pq --fields status,serial,name,owner
```

Parent paths retain their subtrees. Field filters and sorting can use fields
omitted by `--fields`. This selection is inspired by AIP-157 but uses
command-defined paths, not a protobuf FieldMask.

`--field-preview N` accepts a positive count and displays up to N fields,
split between the first `ceil(N/2)` and last `floor(N/2)` fields. The default
is 20 (10 from each end); `--field-preview all` displays all selected fields.

Unknown field paths are checked against the field schema, appear in
`unmatched_fields`, and produce a stderr warning even when no rows are returned.
Valid paths absent from every returned item also appear in `unmatched_fields`
and warn when at least one row is returned; without rows, their presence cannot
be determined.

## Human-readable tables

Commands share the table renderer. Omitted field ranges use `...`. Omitted row
ranges use `... N rows omitted ...`. Selection markers belong to rendering
metadata, not data columns.

```text
  | Status  | ... | Owner              |
  | Running | ... | alice@example.com  |
  | ... 2 rows omitted ...             |
  | Stopped | ... | dave@example.com   |
Returned 2 of 4 PQs; 2 of 4 fields shown.
```

## JSON collections

Filterable, arbitrarily large collections use an object containing an `items`
array and shaping metadata:

```json
{
  "items": [
    {"status": "Running", "owner": "alice@example.com"},
    {"status": "Stopped", "owner": "dave@example.com"}
  ],
  "row_ranges": [{"start": 0, "end": 1}, {"start": 3, "end": 4}],
  "total_rows": 4,
  "omitted_rows": 2,
  "total_columns": 4,
  "omitted_columns": 2,
  "is_complete": false
}
```

`row_ranges` index the filtered, sorted, and reversed result before row
selection. JSON ranges are zero-based and end-exclusive. `omitted_rows` and
`omitted_columns` make truncation explicit; included counts can be derived
from the totals minus those counts. `is_complete` is true when all rows and
selected fields are included.

An optional `columns` array describes displayed fields by name and type when
the field schema comes from the data, such as a Deephaven table whose columns
depend on the table:

```json
{
  "columns": [
    {"name": "Symbol", "type": "java.lang.String"},
    {"name": "Price", "type": "double"}
  ],
  "items": [{"Symbol": "AAPL", "Price": 101.5}],
  "row_ranges": [{"start": 0, "end": 1}],
  "total_rows": 1,
  "omitted_rows": 0,
  "total_columns": 2,
  "omitted_columns": 0,
  "is_complete": true
}
```

Collections whose fields are defined by the command, such as PQ lists, omit
`columns`. PQ lists include `selected_index` and use `null` when the selected
PQ is absent from `items`.

Invalid inputs, repeated single-value flags, incompatible row-selection options,
and invalid viewport endpoints fail with usage guidance.
