# `dh pq`

Manage Enterprise persistent queries and execute code on them.

## Commands

| Command | Behavior |
| --- | --- |
| `dh pq` | List PQs visible to the selected profile. |
| `dh pq use <pq>` | Select a PQ for the profile. |
| `dh pq detail [pq]` | Show one PQ's configuration and runtime state. |
| `dh pq create <name> [settings] [--no-use]` | Create and select a PQ; print its name and serial. |
| `dh pq modify [pq] [settings]` | Update supplied settings. |
| `dh pq start [pq] [--restart] [--wait-until <state>]` | Start a PQ, optionally restart and wait. |
| `dh pq stop [pq] [--wait-until <state>]` | Stop a PQ, optionally wait. |
| `dh pq delete [pq] [-f, --force]` | Confirm and delete a PQ. |
| `dh pq exec [file] [--pq <pq>]` | Run a local script on a PQ. |
| `dh pq exec -c [code] [--pq <pq>]` | Run inline code or code from stdin. |

`<pq>` is an exact name or decimal serial on the server selected by `--profile`,
then `DH_CLI_PROFILE`, then the default profile. Digits select a serial; prefix
`name:` to select a numeric name or one starting with `name:` (e.g.
`name:name:12345` selects `name:12345`). This also applies to `--pq`.
Multiple name matches require a serial. Normalize serial leading zeros; reject
values outside the signed 64-bit range.

| Target | Selects |
| --- | --- |
| `12345` | Serial `12345` |
| `name:12345` | Name `12345` |
| `name:name:12345` | Name `name:12345` |

### PQ in use

```sh
dh pq use prices
dh pq detail
dh pq detail name:12345
dh pq exec -c 'x = 1'
dh pq exec -c 'x = 1' --pq name:12345
```

- Store the selected serial per profile; explicit targets do not change it.
  `use` accepts stopped PQs and is silent on success.
- `create` selects unless `--no-use`; deletion clears the selection. Missing
  or stale selections report how to select a PQ.
- PQ selection does not change the default profile, current console, or `dh exec`.

### List and detail

```text
$ dh pq --filter 'owner = "user-a@example.com" AND status = "Running"' --sort 'name,serial'
  | Status  | Serial | Name   | Owner              |
● | Running | 123    | prices | user-a@example.com |
Returned 1 of 1 PQs.

$ dh pq detail 123 --fields name,serial,owner
Name: prices
Serial: 123
Owner: user-a@example.com
```

- List excludes interactive consoles; `●` marks the selection. Show designated
  status or `Unknown`, returned/matching counts, and shown/selected field counts
  when fields are omitted.
- Detail includes configuration, scheduling, replicas, status, and available
  diagnostics. Help warns that output and agent transcripts may expose secrets
  in environment variables, JVM arguments, or scripts.
- List JSON uses the shared collection structure without column metadata and
  includes `selected_index`. Detail JSON is one object and retains serial and
  name when projected.

### Shared collection shaping

Apply to PQ lists. Small lists without filtering or projection can remain
headerless. Existing commands remain unchanged.

| Flag | Behavior |
| --- | --- |
| `--filter <expression>` | [AIP-160](https://google.aip.dev/160) expression over documented scalar fields. |
| `--sort <fields>` | [AIP-132](https://google.aip.dev/132) ordering; also accepts `asc`. |
| `--reverse` | Reverse the ordered result. |
| `--preview <n\|all>` | Return up to N rows split between first and last; default 20. |
| `--limit <n>` | Return the first N rows; no separate default. |
| `--tail <n>` | Return the last N rows in their original order. |
| `--viewport <start:end>` | Return a zero-based, end-exclusive slice. |
| `--fields <paths>` | Comma-separated field paths, in requested order; [AIP-157](https://google.aip.dev/157)-inspired. |
| `--field-limit <n\|all>` | Positive count or `all`; default 20 displayed fields. |
| `--prune-empty` | Remove null, empty string, empty array, and empty object values recursively. |
| `--max-bytes <n>` | Cap UTF-8 output bytes; default 1,048,576, `0` disables the cap. |
| `--allow-partial` | Allow fewer selected rows to fit the byte cap. |

- [Filter subset](23152_token_improvement_plan.md#filter-syntax): string equality
  and substring are case-insensitive. Sort is case-sensitive, nulls first
  ascending. Serial sorts numerically; JSON uses a decimal string.
- Document each collection's filterable, sortable, and selectable fields and
  their types in command help and the user reference.
- Filter → sort → reverse → row selection → prune → fields. PQ sort ties retain
  observed order; omitted sort uses server order.
- `--preview N` returns all rows when at most N match; otherwise first
  `ceil(N/2)` and last `floor(N/2)`. The default preview returns first and
  last 10. Preview, limit, and tail accept `0` for no rows; `--preview all`
  requests all rows subject to the byte cap.
- Viewport uses Python-style slices: omitted endpoints mean start/end, negative
  indexes count from the end, and endpoints clip to the filtered, sorted result.
  An empty or reversed interval returns no rows. `--viewport=:` selects all.
  Explicit row-selection flags replace the default preview and are exclusive.
- Field limit uses the same first/last split. JSON ranges are zero-based and
  end-exclusive; counts describe matching rows and selected fields.
  `is_complete` requires all rows and selected fields.
- `--fields` and `--prune-empty` also apply to detail. Parent paths retain
  subtrees; absent valid paths appear in `unmatched_fields` and warn on stderr,
  except for empty collections. Filter and sort may use unselected fields.
- Invalid inputs and repeated single-value flags fail with usage guidance.
- Byte cap covers UTF-8 stdout, metadata, and the trailing newline; overflow
  fails before writing. Detail is always all-or-nothing.
- List `--allow-partial` returns the largest first/last split of whole selected rows
  that fits, with omission counts and valid JSON. Zero rows are allowed; fail
  if the empty result exceeds the cap.
- Share human table rendering with other tabular output, including Deephaven
  tables; support PQ's selection marker without making it a data column.
- Reserve `--where` for native table expressions and `--columns` /
  `--column-limit` as potential table aliases. Table filtering is a follow-up.

```text
$ dh pq --sort name --fields status,serial,name,owner --preview 2 --field-limit 2
  | Status  | ... | Owner              |
  | Running | ... | alice@example.com  |
  | ... 2 rows omitted ...             |
  | Stopped | ... | dave@example.com   |
Returned 2 of 4 PQs; 2 of 4 fields shown.
```

```sh
dh pq --viewport=10:-10  # Omit the first and last 10 rows.
dh pq --viewport=-10:    # Last 10 rows.
```

```text
$ dh pq --sort name --fields name --preview all --max-bytes 128 --allow-partial
  | Name               |
  | alpha-feed         |
  | ... 2 rows omitted ... |
  | zebra-feed         |
Returned 2 of 4 PQs.
```

### Collection JSON

Filterable, arbitrarily large collections use an object containing `items` as
an array of row objects, row ranges, counts, and completeness.
An optional `selected_index` identifies a selected returned row by zero-based
index in `items`; it is `null` when no selected row is returned. PQ lists
always include it, including after filtering or truncation. `--prune-empty`
does not remove this metadata.

`dh pq -o json --sort name --fields status,serial,name,owner --preview 2 --field-limit 2`:

```json
{
  "items": [
    {"status": "Running", "owner": "alice@example.com"},
    {"status": "Stopped", "owner": "dave@example.com"}
  ],
  "selected_index": 0,
  "row_ranges": [{"start": 0, "end": 1}, {"start": 3, "end": 4}],
  "total_rows": 4,
  "omitted_rows": 2,
  "total_columns": 4,
  "omitted_columns": 2,
  "is_complete": false
}
```

An optional `columns` array describes displayed columns by name and type, in
display order, for collections with arbitrary rather than fixed fields.
PQ lists omit it. Example for a future Deephaven table:

```json
{
  "columns": [{"name": "Symbol", "type": "java.lang.String"}, {"name": "Price", "type": "double"}],
  "items": [{"Symbol": "AAPL", "Price": 101.5}],
  "row_ranges": [{"start": 0, "end": 1}],
  "total_rows": 1,
  "omitted_rows": 0,
  "total_columns": 2,
  "omitted_columns": 0,
  "is_complete": true
}
```

### Create and modify

```sh
dh pq create prices --script-path /queries/prices.py --language Python \
  --server analytics --heap-size-gb 8
dh pq modify prices --json '{"heapSize":16,"enabled":false}'
dh pq start prices --restart --wait-until STARTED
```

```text
Created prices:123
```

- `[settings]` or `--json` supplies a JSON object with editable field names;
  `--json` takes precedence. Flags override JSON; the create positional name
  is authoritative. Document each setting's flag, JSON field, and type in help
  and the user reference. Type-specific fields use JSON.
- Expose editable settings including scheduling, scheduled restart behavior,
  replicas, permissions, and worker controls. Create uses server defaults;
  prompts name the required flag.
- Modify preserves omitted fields; `null` clears permitted fields. Reject empty
  updates and unknown or read-only fields; report supported version conflicts.
- Validate before submission; modify returns no output after acknowledgment,
  including in JSON mode. Running workers may retain old settings until restart;
  use `start --restart` separately.

### Start, stop, and delete

```sh
dh pq start prices --restart --wait-until STARTED
dh pq stop 123 --wait-until DONE
dh pq delete 123 --force
```

- Default: return after server acknowledgment; success prints nothing.
- Already started without `--restart`: report `Already started`, exit 0, and
  submit nothing. Report why disabled or non-startable queries cannot start.
- `--wait-until`: start accepts `STARTED` (`Running`) or `DONE`; stop accepts
  `STOPPED` (`Stopped`) or `DONE`. Reject other values. `DONE` waits for
  transition success or failure, not server `Completed`; failure exits nonzero.
- Waits have no deadline. Restart requires evidence of the requested restart,
  not an already running observation. If unobservable, report unsupported.
- Interruption or lost response reports last state, acknowledgment, outcome,
  and `dh pq detail <serial>` follow-up.
- Delete prompts; `--force` approves deletion and implies `--no-prompt`.
  Other missing required input fails with guidance rather than prompting.
  `--no-prompt` alone does not approve deletion; `--force` is required with
  `--no-prompt` or no terminal. Finish questions before submission.
- Apply the same `--force` behavior to `dh console delete`.

### Execution

- Use `dh exec` source forms on the running designated worker without changing
  selection; report PQ and actual worker identity, including replica slot and
  process ID when available, and export changes. Script errors include traceback
  and partial changes; interruption after submission reports unknown remote outcome.

## Errors

| Code | Exit | Cause / hint |
| --- | --- | --- |
| `usage` | 2 | Invalid input, ambiguous target, incompatible options, or missing confirmation. |
| `pq_required` | 2 | No PQ selected; use `dh pq use <pq>`. |
| `pq_not_found` | 2 | PQ is unknown or deleted; list PQs. |
| `cancelled` | 3 | Interrupted; report phase, known outcome, and follow-up. |
| `pq_forbidden` | 4 | Server denied access; identify target and profile. |
| `pq_not_ready` | 5 | Exec target is not running. |
| `pq_unsupported` | 5 | Community or server lacks the requested operation or state. |
| `pq_failed` | 5 | Request, wait, or configuration conflict failed; include server reason. |
| `exec_failed` | 5 | Script failed; include traceback and partial changes. |
| `output_too_large` | 5 | Serialized result exceeds the byte cap; narrow it or change `--max-bytes`. |

Existing authentication, network, and output errors retain their codes.
Mutation failures distinguish rejection from unknown outcome and warn against
blind retries when a request may have been accepted.

## Implementation

| Path | Contents |
| --- | --- |
| `src/actions/pq/` | Discovery, selection, settings, lifecycle, and execution. |
| `src/commands/pq/` | Command specs, questions, flags, and presentation; register under root. |
| `src/actions/collection/` | Shared typed field vocabulary, shaping, counts, and projection. |
| `src/commands/console/`, `src/cli/` | Refactor console deletion and prompt handling for `--force`. |
| `src/cli/`, `src/output.ts`, `src/errors.ts` | Empty success and failure reports. |
| `tests/pq/`, `tests/collection/`, integration tests, `docs/` | Contracts, server behavior, and user reference. |

Dependencies: authenticated Enterprise client, worker connections, exec source
parsing and lifecycle.

- Login loads an initial controller subscription; `getKnownConfigs()` reads the
  local collection. Row selection does not reduce initial discovery. Copy
  fields before shaping and verify completeness.
- Server-side `QueryInfo` table discovery is a follow-up; validate visibility
  and snapshot semantics before adopting it.
- `getEditableQuery`, `createQuery`, `saveQuery`, `restartQueries`, and
  `stopQueries` provide configuration and lifecycle operations. Start uses
  `restartQueries` only when startable; JS API serials are decimal strings.
- Map editable settings from Enterprise's `EditableQueryInfo` and query editor
  (`QueryEditorPanel`, `QuerySchedulingTab`, `QueryScheduler`), including
  `restartWhenRunning`. Save with `doRestart=false`; the controller governs
  scheduling and worker changes.
- Reuse worker/session acquisition and exec change handling; generalize
  CLI-console-only resolution instead of treating a PQ as a CLI console.
- Verify query-type membership, defaults, lifecycle, scheduling, and concurrency
  against supported Enterprise servers; close clients through the lifecycle.

## Stack

| # | PR | Contents | ~Lines |
| --- | --- | --- | --- |
| 1 | Documentation | User-facing PQ and collection behavior, examples, and constraints; mark unimplemented features as planned. | 300 |
| 2 | Collection shaping | Field vocabulary, parser, ordering, projection, preview, JSON records, shared human table rendering, byte cap, tests. | 800 |
| 3 | PQ discovery | Enterprise list/detail/use, per-profile selection, tests/docs. | 800 |
| 4 | PQ create | Server defaults, settings input, create, tests/docs. | 800 |
| 5 | PQ modify | Sparse overlay, scheduling controls, conflicts, tests/docs. | 800 |
| 6 | PQ lifecycle | Start, stop, delete, acknowledgment, waits, console `--force` refactor, tests/docs. | 800 |
| 7 | PQ execution | Explicit PQ worker and shared exec behavior, tests/docs. | 800 |

## Out of scope

- `dh pq object` listing and object operations, pending the object ticket.
- PQ logs, file-based settings input, and an editable detail projection (possible follow-ups).
- General `--schema` discovery (possible follow-up).
- Arbitrary-table output and its optional column metadata (follow-up).
- Other JSON orientations (possible follow-up).
- Explicit replica selection for exec and language inference from script paths (possible follow-ups).
- Built-in `jq` or similar output expressions; pipe JSON to an external tool.
- Global application of shaping to existing commands (possible follow-up).
- Live subscriptions, stable pagination cursors, and cross-call snapshots.

## Done when

- [ ] (PR 1) Documentation covers planned behavior and examples, clearly
  distinguishing it from shipped functionality.
- [ ] (PR 2) Filter grammar, typed fields, sort and reverse order, projection,
  pruning, row-selection modes and conflicts, negative and omitted viewport
  endpoints, record JSON, shared table rendering, byte caps, and partial
  results have tests, including zero rows and an unfit empty result.
- [ ] (PR 3) Initial discovery, list/detail/use, selection per profile, stale
  targets, numeric names and serials, names starting with `name:`, permissions,
  and record JSON with omission metadata and selected indexes are covered,
  including selections omitted by filtering or truncation.
- [ ] (PR 4) Create covers settings, defaults, `--no-use`, returned serial, and
  uncertain submission outcomes.
- [ ] (PR 5) Modify preserves omitted fields, handles permitted clears and
  concurrent edits, and covers scheduled restart settings without restart-on-save.
- [ ] (PR 6) Start, restart, stop, delete, valid and invalid wait modes,
  already-started exit status, terminal failures, cancellation, and
  post-acknowledgment continuation are covered.
- [ ] (PR 6) PQ and console delete test `--force` without prompts, missing
  required input, and `--no-prompt` without `--force`.
- [ ] (PR 7) File, inline, and stdin execution, `--pq` target resolution,
  designated worker identity, traceback, partial changes, and cancellation
  cleanup are covered.
- [ ] (PRs 3–7) Enterprise integration tests establish the server and worker
  capabilities assumed by each shipped command.
