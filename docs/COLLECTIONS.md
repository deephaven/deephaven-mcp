# Collection shaping

Commands that return filterable or arbitrarily large collections use these
options to control filtering, ordering, row selection, fields, pruning, output
size, and JSON shape.

## Options

| Option | Behavior |
| --- | --- |
| `--filter <expression>` | AIP-160 expression over documented scalar fields. |
| `--sort <fields>` | AIP-132 field ordering. Also accepts `asc`. |
| `--reverse` | Reverse the ordered result. |
| `--preview <n\|all>` | Split up to N rows between the first and last rows; default 20 (10 from each end). |
| `--limit <n>` | Return the first N rows. |
| `--tail <n>` | Return the last N rows in their original order. |
| `--viewport <start:end>` | Return a zero-based, end-exclusive Python-style slice. |
| `--fields <paths>` | Select comma-separated field paths in the requested order. |
| `--field-limit <n\|all>` | Display N fields or `all`. |
| `--prune-empty` | Recursively remove nulls, empty strings, empty arrays, and empty objects. |
| `--max-bytes <n>` | Limit UTF-8 output to N bytes; default 1,048,576. Use `0` to disable the limit. |
| `--allow-partial` | Permit fewer selected rows when needed to fit the byte limit. |

Every command documents which fields are filterable, sortable, and selectable
and each field's type.

## Filter

The filter subset supports string equality and substring matching:

```text
owner = "user-a@example.com"
status = "Running"
name : "feed"
```

String equality and substring matching are case-insensitive. The exact operator
and field grammar are documented by the command that defines the collection.

## Sort and reverse

Sorting is case-sensitive. Null values sort first in ascending order. Serial
fields sort numerically. JSON serial values are decimal strings.

Comma-separated fields define sort precedence. `asc` is accepted after a field
name. Sort ties retain the collection's observed order. With no sort, the
command uses server or source order.

```sh
dh pq --sort 'name,serial'
dh pq --sort 'name asc,serial'
dh pq --sort name --reverse
```

## Row selection

Apply operations in this order:

1. Filter
2. Sort
3. Reverse
4. Row selection
5. Prune empty values
6. Project fields

`--preview N` returns all rows when N is at least the match count. Otherwise,
it returns a split between rows at the start and end.

`--limit N` returns the first N rows. `--tail N` returns the last N rows in
their original order. Both keep row order. `--preview all` requests all rows
subject to the byte limit.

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

## Fields and pruning

`--fields` accepts comma-separated paths and preserves requested order:

```sh
dh pq --fields status,serial,name,owner
```

Parent paths retain their subtrees. Field filters and sorting can use fields
omitted by `--fields`.

`--field-limit N` limits displayed fields with the same first/last split used
for preview results. `--field-limit all` disables the field display limit.
The default limit is 20 fields.

Absent valid field paths appear in `unmatched_fields` and produce a stderr
warning. Empty collections do not warn for absent paths.

`--prune-empty` removes empty values recursively before field projection.
It does not remove collection metadata.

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

`row_ranges` are source-result indexes. JSON ranges are zero-based and
end-exclusive. `is_complete` is true when all rows and selected fields are
included.

An optional `columns` array describes collections with arbitrary fields:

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

Collections with fixed fields omit `columns`. PQ lists include `selected_index`
and use `null` when the selected PQ is absent from `items`.

## Output limits

The byte limit covers UTF-8 stdout and metadata. The command validates the
result before writing. Overflow fails with
`output_too_large`.

Detail output is always all-or-nothing.

With `--allow-partial`, a collection returns the largest first/last split of
whole selected rows that fits. The result remains valid JSON or table output
and reports omitted rows. It can return zero rows. If the empty result exceeds
the byte limit, the command fails rather than returning partial metadata.

Invalid inputs, repeated single-value flags, incompatible row-selection options,
and invalid viewport endpoints fail with usage guidance.
