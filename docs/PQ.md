# Persistent queries

`dh pq` manages Enterprise persistent queries (PQs) and runs code on PQ
workers.

## Commands

| Command | Purpose |
| --- | --- |
| `dh pq` | List PQs visible to the selected profile. |
| `dh pq use <pq>` | Select a PQ for the profile. |
| `dh pq detail [pq]` | Show a PQ's configuration and runtime state. |
| `dh pq create <name> [settings] [--no-use]` | Create a PQ, optionally selecting it. |
| `dh pq modify [pq] [settings]` | Update supplied settings. |
| `dh pq start [pq] [--restart] [--wait-until <state>]` | Start or restart a PQ. |
| `dh pq stop [pq] [--wait-until <state>]` | Stop a PQ. |
| `dh pq delete [pq] [-f, --force]` | Delete a PQ. |
| `dh pq exec [file] [--pq <pq>]` | Run a local script on a PQ worker. |
| `dh pq exec -c [code] [--pq <pq>]` | Run inline code or code from stdin. |

`--profile <name>` applies to every command.

## Targets

A PQ target is an exact name or decimal serial on the Enterprise server selected
by `--profile`, `DH_CLI_PROFILE`, or the default profile.

| Target | Selects |
| --- | --- |
| `12345` | Serial `12345` |
| `name:12345` | Name `12345` |
| `name:name:12345` | Name `name:12345` |

Digits select serials. Prefix numeric names or names beginning with `name:` with
`name:`. Multiple name matches require a serial.

The same syntax applies to `--pq`.

```sh
dh pq use prices
dh pq detail
dh pq detail name:12345
dh pq exec -c 'x = 1'
dh pq exec -c 'x = 1' --pq name:12345
```

Each profile stores one selected serial. `use` accepts stopped PQs and prints
nothing on success. `create` selects the new PQ unless `--no-use` is set.
Deleting the selected PQ clears the selection.

An explicit target does not change the selected PQ.

## List and detail

The list excludes interactive consoles. `●` marks the selected PQ.
Status represents the designated worker. By default, the list selects
`status,serial,name,owner`; `--field-preview` limits the selected fields rather
than selecting 20 fields by default.

```text
$ dh pq --filter 'owner = "user-a@example.com" AND status = "Running"' --sort 'name,serial'
  | status  | serial | name   | owner              |
● | Running | 123    | prices | user-a@example.com |
Returned 1 of 1 PQs.
```

The list shows `Unknown` when a status is unavailable, plus matching and
returned counts. When fields are omitted, it also shows shown and selected field
counts.

`detail` includes configuration, scheduling, replicas, status, and available
diagnostics.

```text
$ dh pq detail 123 --fields name,serial,owner
name: prices
serial: 123
owner: user-a@example.com
```

Detail and diagnostic output can contain secrets from environment variables,
JVM arguments, and scripts. JSON writes to stdout. Warnings write to stderr.

## Collection shaping

PQ lists support the shared [collection shaping](COLLECTIONS.md) contract.
`--fields` also applies to `detail`.

```sh
dh pq --sort name --fields status,serial,name,owner --preview 2 --field-preview 2
dh pq -o json --sort name --fields status,serial,name,owner --preview 2 --field-preview 2
```

PQ lists always include `selected_index`. It identifies the selected PQ in
`items`, or is `null` when the selected PQ is absent.

## Create and modify

```sh
dh pq create prices --git-script-path queries/prices.py --language Python \
  --server analytics --heap-size-gb 8
dh pq modify prices --heap-size-gb 16 --disabled
dh pq modify prices --env MODE=test --env REGION=east
dh pq modify prices --json '{"heapSize":16,"enabled":false}'
dh pq start prices --restart --wait-until STARTED
```

The [PQ field reference](PQ_FIELDS.md) lists the settings flags, their JSON
field names, and value types. Use the same flags for create and modify, except
`--pq-name`, which renames an existing PQ.

Create uses the positional name as its authoritative name. `[settings]` or
`--json` supplies a JSON object with editable field names. `--json` takes
precedence over positional JSON settings. Flags override matching JSON fields.

Create uses server defaults. Modify preserves omitted fields; supplied arrays
replace existing arrays rather than appending. Repeatable flags replace their
whole corresponding array, so include all entries to retain. Inspect
`dh pq detail` before changing a list or scheduling. Use an empty JSON array to
clear a list, or `null` for fields that permit clearing. Modify rejects empty
updates, unknown or read-only fields, and supported server-version conflicts.

`--script-body` supplies inline code; `--script-body-path` reads a local file
or `-` for stdin and stores its contents. `--git-script-path` references a
path in the server's script repository. Supply only one script source.

`--schedule` and `--auto-delete-timeout` are mutually exclusive. The latter
installs a temporary scheduler with the specified idle timeout in seconds;
`0` installs a permanent continuous scheduler. It changes scheduling and the
type-specific termination delay. Do not combine it with those settings in JSON.

Editable settings include scheduling, scheduled restart behavior, replicas,
permissions, and worker controls. Running workers may retain old settings until
restart. Use `start --restart` after a modify that requires a restart.

Modify prints no success output, including in JSON mode.

## Start, stop, and delete

```sh
dh pq start prices --restart --wait-until STARTED
dh pq stop 123 --wait-until DONE
dh pq delete 123 --force
```

Start and stop return after server acknowledgment and print nothing on success.
Already started PQs report `Already started` and submit no start request unless
`--restart` is set.

Start waits accept `STARTED` (`Running`) and `DONE`. Stop waits accept `STOPPED`
(`Stopped`) and `DONE`. Other values fail. `DONE` waits for a successful or
failed transition, not server `Completed`.

Restart requires evidence that the restart occurred. If that state is
unobservable, the command reports it as unsupported.

Delete prompts for confirmation unless `--force` is set. `--force` also
suppresses other prompts; missing required input produces an error with
guidance. `--no-prompt` alone does not confirm deletion, so use `--force` with
`--no-prompt` or in a non-interactive terminal.

## Execution

> **Use caution:** `dh pq exec` runs code in a live PQ worker. Changes to
> its state or objects can affect the running query and its consumers.

`dh pq exec` accepts the shared `dh exec` source forms:

```sh
dh pq exec /queries/prices.py --pq prices
dh pq exec -c 'x = 1' --pq 123
dh pq exec -c --pq prices < script.py
```

Execution runs scripts or inline code on the running designated worker.

Output includes the PQ and actual worker identity, including replica slot and
process ID when available, and the exported value changes.

Script failures include a traceback and partial changes. Interruption after
submission reports an unknown remote outcome.

## Filterable and selectable fields

Filter, sort, and select with `name`, `serial`, `status`, `owner`, `server`,
`enabled`, `language`, and `heapSizeGb`.

The complete PQ field reference is in [PQ fields](PQ_FIELDS.md). It covers
configuration, scheduling, permissions, worker controls, replicas, runtime
diagnostics, and type-specific fields.

## Error codes

| Code | Exit | Cause |
| --- | --- | --- |
| `usage` | 2 | Invalid input, ambiguous target, incompatible options, or missing confirmation. |
| `pq_required` | 2 | No PQ is selected. Use `dh pq use <pq>`. |
| `pq_not_found` | 2 | The PQ is unknown or deleted. |
| `cancelled` | 3 | Interrupted. |
| `pq_forbidden` | 4 | The server denied access for the target and profile. |
| `pq_not_ready` | 5 | The execution target is not running. |
| `pq_unsupported` | 5 | The server lacks the requested operation or state. |
| `pq_failed` | 5 | A request, wait, or configuration conflict failed. |
| `exec_failed` | 5 | A script failed. |

Existing authentication, network, and output errors retain their codes.
