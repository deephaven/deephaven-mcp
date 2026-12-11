# Exec traceback output

Shorten script errors on a best-effort basis while retaining the full error from
the same execution.

## Output

```text
$ dh exec -c 'missing_name'
✖ Script execution failed
  Console abc123.
  Traceback (most recent call last):
    File "<string>", line 1, in <module>
  NameError: name 'missing_name' is not defined
  Full error: /path/to/cache/exec-errors/example.txt
```

- Trim only recognized infrastructure frames; keep exception messages, source
  locations, and chained causes. Leave unfamiliar formats unchanged by the
  heuristic.
- Heuristic trimming is best effort; an error may be returned in full.
- Cap the displayed error detail at 4 KiB of UTF-8, keeping its beginning and
  end. Show the full-error file path when trimming or applying the cap.
- JSON errors include the shortened detail and a `tracebackFile` path. Human,
  silent, and JSON errors remain on stderr.
- Remove errors older than 24 hours when saving another. Files remain until a
  later save or manual deletion. Tracebacks may contain sensitive data.
- If saving fails, output the original error instead. Unchanged errors need no
  file. No rerun or full-trace flag is required.
- Preserve `exec_failed`, exit 5, console identity, and partial changes.

## Implementation

| Path | Contents |
| --- | --- |
| `docs/CONSOLE.md` | Output, file location, retention, and sensitivity |
| `src/actions/console/` | Trace filtering, private cache files, and exec integration |
| `src/errors.ts`, `src/output.ts` | Full-error path in human and JSON reports |
| `tests/console/`, `tests/enterprise_console_integration.test.ts` | Fixtures, failure handling, and opt-in live validation |

- Keep exact original error text in an owner-only file under the CLI cache.
- Use timestamped, random filenames and exclusive creation; retry collisions.
  Remove only trace files older than 24 hours. Use platform-appropriate private
  permissions.
- The server returns a formatted string; leave ambiguous traces intact.

## Out of scope

- Structured server exception protocol (follow-up).
- Worker log streaming.

## Done when

- [ ] Exact error text is saved privately; concurrent writes use distinct files.
- [ ] Saving an error removes trace files older than 24 hours.
- [ ] Sanitized Python and Groovy fixtures cover syntax errors, nested
  causes, multiline messages, and unknown formats.
- [ ] Trimmed errors retain useful diagnostics and point to the exact
  original; save failures return the full original.
- [ ] Errors over 4 KiB retain their beginning and end, respect UTF-8
  boundaries, and point to the full original in human and JSON output.
- [ ] Live Python and Groovy failures validate recognized cases and fallback
  behavior; neither language requires every error format to be trimmed.
- [ ] Human, silent, and JSON errors retain existing failure metadata.
