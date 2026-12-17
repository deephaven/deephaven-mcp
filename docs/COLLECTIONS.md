# Collection shaping

Commands that return filterable or arbitrarily large collections use these
options to control filtering, ordering, item selection, fields, and JSON shape.

## Options

| Option | Behavior |
| --- | --- |
| `--filter <expression>` | AIP-160-based filtering over documented scalar fields, with a string `:` extension. |
| `--sort <fields>` | AIP-132-style field ordering, with an additional `asc` suffix. |
| `--reverse` | Reverse the ordered result. |
| `--preview <n\|all>` | Split up to N items between the first and last items; default 20 (10 from each end). `all` can produce very large output. |
| `--head <n>` | Return the first N items. |
| `--tail <n>` | Return the last N items in their original order. |
| `--viewport <start:end>` | Return a zero-based, end-exclusive Python-style slice. |
| `--fields <paths>` | Select comma-separated field paths in the requested order. |
| `--field-preview <n\|all>` | Display up to N available fields split between the first and last; exclusive with `--fields`. |
| `--truncate <n>` | Limit each human-readable cell to N display columns; default 40, or 0 for no limit. |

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

## Item selection

Apply operations in this order:

1. Filter
2. Sort
3. Reverse
4. Item selection
5. Project fields

`--preview N` returns all items when N is at least the match count. Otherwise,
it returns the first `ceil(N/2)` and last `floor(N/2)` items.

`--head N` returns the first N items. `--tail N` returns the last N items in
their original order. Both select from the filtered, sorted, and reversed
result and keep that order. `--preview all` requests all items.

> **Warning:** `--preview all`, `--viewport=:`, and large selection counts can
> produce very large output and consume substantial resources. Even the default
> preview can be large if individual items are large. Agent harnesses may
> truncate, offload, or reject captured output; `is_complete` describes the
> command's output, not what the harness delivered to the agent.

For a complete JSON result without sending it all through an agent's captured
output, redirect stdout to a file and inspect the file in pieces:

```sh
dh pq -o json --preview all --field-preview all > pqs.json
```

Check that the command succeeded before using the file. The file may contain
sensitive data. Redirection does not eliminate memory, disk, or other resource
limits.

Preview, head, tail, and viewport replace the default preview. They are
exclusive; combining them is invalid.

Head, tail, and preview accept `0` for no items.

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
- An empty or reversed interval returns no items.

## Fields

`--fields` accepts comma-separated paths and preserves requested order:

```sh
dh pq --fields status,serial,name,owner
```

Parent paths retain their subtrees. Field filters and sorting can use fields
omitted by `--fields`. This selection is inspired by AIP-157 but uses
command-defined paths, not a protobuf FieldMask.

`--field-preview N` accepts a positive count and displays up to N fields,
split between the first `ceil(N/2)` and last `floor(N/2)` available fields.
`--field-preview all` displays all available fields. It cannot be combined with
`--fields`; when neither is supplied, the command's default fields are used.
Commands without default fields preview the first and last 10 available fields.

Unknown field paths are checked against the field schema, appear in
`unmatched_fields`, and produce a stderr warning even when no items are returned.
Valid paths absent from every returned item also appear in `unmatched_fields`
and warn when at least one item is returned; without items, their presence
cannot be determined.

Invalid inputs, repeated single-value flags, incompatible item-selection options,
and invalid viewport endpoints fail with usage guidance.

## Human-readable tables

Commands share the table renderer. Omitted field ranges use `...`. Omitted row
ranges use `... N rows omitted ...`. Selection markers belong to rendering
metadata, not data columns.

Field names that fit within the displayed data column stay on one line;
otherwise, they wrap at dots. Join header lines to obtain the full path.
Headers are not truncated.

Long cells are truncated with `…` within the limit; `--truncate 0` shows their
full values.
Cells wider than 40 display columns wrap onto aligned continuation lines,
marked with `/` instead of the left-hand `|`. Tables display null as `null`,
empty strings as `""`, and absent fields as blank cells. Strings matching
these markers, or beginning with `"`, are quoted. JSON output is not affected.
When a table exceeds the known terminal width, a warning suggests ways to
reduce its width. Redirected output does not include this warning.

```text
  | status  | ... | owner              |
  | Running | ... | alice@example.com  |
  | ... 2 rows omitted ...             |
  | Stopped | ... | dave@example.com   |
Returned 2 of 4 PQs; 2 of 4 fields shown.
```

## JSON collections

Filterable, arbitrarily large collections use an object containing an `items`
array and shaping metadata. PQ lists also include `selected_index`, which is
`null` when the selected PQ is absent from `items`.

```json
{
  "items": [
    {"status": "Running", "owner": "alice@example.com"},
    {"status": "Stopped", "owner": "dave@example.com"}
  ],
  "selected_index": 0,
  "item_ranges": [{"start": 0, "end": 1}, {"start": 3, "end": 4}],
  "total_items": 4,
  "omitted_items": 2,
  "total_fields": 4,
  "omitted_fields": 2,
  "is_complete": false
}
```

`item_ranges` index the filtered, sorted, and reversed result before item
selection. JSON ranges are zero-based and end-exclusive. `total_fields` and
`omitted_fields` count selected fields and omitted fields, respectively, for
any collection. `omitted_items` and `omitted_fields` make truncation explicit;
included counts can be derived from the totals minus those counts.
`is_complete` is true when all items and selected fields are included.
