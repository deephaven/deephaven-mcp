# CLI testing harness

An agent exercises the `dh` CLI and records every run: what was typed, stdout, stderr,
exit code, and timings. Each session renders to an HTML page that looks like the terminal
did, plus a Markdown transcript for tickets. A coverage table, computed from
`dh agents -o json`, shows what the session touched.

Everything lives in the skill `.agents/skills/dh-cli-harness/`, with its scripts under
`scripts/`. Recordings go in `cli-runs/` (git-ignored).

## Recording

- Bun only. `bun:ffi` calls libc `openpty` twice: one PTY for stdin and stdout, one for
  stderr. The slave fds go to `Bun.spawn({ stdio })`. `dh` sees a terminal on all three
  fds, at the session's size, and the recorder still tells the two output streams apart.
  `Bun.spawn({ terminal })` can't be used: it puts all three streams on one PTY and
  ignores a `stderr` override.
- The child gets no controlling terminal. `Bun.Terminal` doesn't give it one either.
  `^C` typed into the PTY is only echoed and never raises SIGINT, so interrupts are a
  `--signal` action that signals the process directly.
- libc: `libc.so.6` on Linux, `libSystem.B.dylib` then `libutil.dylib` on macOS.
  Windows has no PTY path; `--pipe` works everywhere.
- Every output chunk is stored with its stream (`out`/`err`) and its offset in ms from
  spawn. Input is stored the same way (`in`).
- Session binary: `<session>/bin/dh`, first on `PATH`. `new --dh build` (the
  default) compiles the working tree with `scripts/build.ts`; `--dh installed`
  copies the `dh` on `PATH` and its `dh.meta`; `--dh channel:<name>[@<version>]`
  runs the repo's `install.sh` with `DH_CLI_CHANNEL`, `DH_CLI_INSTALL_DIR`,
  `DH_CLI_INSTALL_NO_MODIFY_PATH=1` and, for a version, `DH_CLI_INSTALL_VERSION`;
  `--dh <path>` copies that binary.
  `dh channel use` replaces the binary it runs as, so it only ever replaces the copy.
- Session environment: `HOME=<session>/home`, `DH_CLI_CONFIG_DIR=<session>/config`,
  `DH_CLI_AUTO_UPDATE=off`, `TERM=xterm-256color`, and no inherited `DH_*`
  variables. `--pass-env NAME` (on `new` for every step, or on `run`) copies a
  variable from the recorder's environment and redacts its value; only the name
  is stored.
- Redaction: values given with `--secret K=V` or `--redact`, and PEM private key
  blocks, become `[REDACTED]` before anything is written to disk.

## Script contract

`bun .agents/skills/dh-cli-harness/scripts/rec.ts <command>`:

| Command | Behavior |
| --- | --- |
| `new <dir> [--dh build\|installed\|channel:<name>[@<version>]\|<path>] [--pass-env NAME] [--title t] [--cols n] [--rows n]` | Create the session: `session.json`, `config/`, `home/`, and `manifest.json` from `dh agents -o json`. |
| `run <dir> [options] -- <argv...>` | Record one step as `steps/NNN.json` and `steps/NNN.cast`, then print the step number, exit code, timings and plain stdout and stderr. Exits 0 unless the recorder itself failed. |
| `mark <dir> <step> [--verdict pass\|fail\|info] [--note text]` | Set a step's verdict or note after the fact. |
| `waive <dir> <target> --reason <text>` | Record why a gap can't be covered; it's closed. |
| `defer <dir> <target> --reason <text>` | Record why a gap waits (a dh feature or fix to land); it stays open and counted. Stored in `waivers.json` with `"deferred": true`. |
| `render <dir>` | Write `report.html` and `report.md`, print the coverage summary and unexplained gaps; exit 3 while any remain. |
| `combine <out> [--title t] [<name>=]<dir>...` | One report over two or more sessions into `<out>/report.html` and `report.md`: coverage over all their steps, their waivers merged (first reason wins). Steps are labeled `<name> #<n>` with anchor `<name>-step-<n>`; `<name>` defaults to the directory name minus a leading `YYYY-MM-DD-`. Refuses sessions whose `manifest.json` differ, or two sessions with one name. Exits 3 like `render`. |

`run` options:

- `--title <text>`, `--note <text>`: the step heading and the agent's expectation or finding.
- `--want-exit <n>`: expected exit code. The verdict becomes pass or fail unless `mark` overrides it.
- `--pipe`: pipes instead of PTYs. stdin is `/dev/null` unless `--stdin`/`--stdin-file` is given.
- Interaction, run in order: `--wait-for <regex>` (on ANSI-stripped stdout+stderr after the previous match, then until output is quiet for 150 ms), `--send <keys>` (one write per key, 20 ms apart; an escape sequence is one key; escapes `\r \n \t \e \xNN`), `--paste <text>` (one write), `--sleep <ms>`, `--signal <SIGNAME>`.
- `--env K=V`, `--secret K=V` (env plus redaction), `--pass-env NAME`, `--redact <text>`.
- String option values may start with a dash: `--opt value` is rewritten to `--opt=value` before parsing.
- Any action error makes the step fail, whatever `--want-exit` says.
- `--timeout <s>`: default 120. On expiry: SIGTERM, then SIGKILL 2 s later; the step records `timedOut: true`.

Step JSON fields: `n, title, note, verdict, mode (tty|pipe), argv, env (added vars), cwd,
startedAt (ISO), firstOutputMs, durationMs, exit, signal, timedOut, wantExit, events:
[{t, s: "out"|"err"|"in"|"sig", d}]`.

## Rendering

- Terminal view: the out and err chunks, merged by time, replayed into `@xterm/headless`
  at the session size with scrollback. A small serializer writes cells as styled spans.
  Lines written by stderr get a red left border. Cursor movement, Ink redraws and
  spinners render as the final screen, not as raw escape codes.
- Plain text per stream (for `report.md` and the `run` summary): each stream replayed
  alone into its own headless terminal, read back as text.
- `.cast`: asciicast v2 (out and err as `o`, input as `i`), for `asciinema play`.
- `report.html`: self-contained, with no external assets, so it publishes
  as a Claude artifact as-is; light and dark themes follow the system setting
  or a `data-theme="light"|"dark"` on the root (the terminal panels stay dark); a generic `claude:search` meta description names
  nothing session-specific. Session metadata,
  counts, the failures list (each entry prefixed with the step's command, such
  as `dh auth login`) and coverage totals, then one collapsible section
  per top-level command (`dh`, `dh auth`, `dh exec`, …), one for error codes,
  and one for steps that name no command. The header's pass, fail and info counts are
  toggle buttons, all on by default: turning one off hides that verdict's step
  panels and steps-table rows (fail also hides the Failures list), hides each section with no step left (error
  codes included) and adds `· N shown` to the rest. Coverage tables don't
  filter. A link into a hidden step turns every filter back on. Sections start collapsed; each
  summary line shows ✗ (a step failed), ○ (unexplained gaps, or stale or
  unknown waivers) or ✓, with step, failure (in red), gap and waiver counts.
  An open section's summary line sticks to the top of the window while its
  content scrolls, so it can be collapsed from anywhere. Inside:
  stale or unknown waivers if any, the section's Waived list with reasons, its
  commands' coverage rows (a command's name is red if never run, orange if run
  with a mode or flag still an unexplained gap, green otherwise; an empty mode
  cell or a listed flag is an open gap; a waived one shows a grey `waived`
  link to its reason; in every step-link cell, failed steps come first and
  are red; global options in `dh`; the codes table in error codes, where an
  unseen code is orange, like the ○ it causes, and a waived one grey),
  a steps table (step, command, mode,
  exit, verdict, first output, duration), then one panel per step: header,
  note, terminal view, input events, and collapsible stdout-only and
  stderr-only text. Each step has an anchor, `#step-N`; following one opens
  its section.
- Section of a step: the top-level command of its matched command path. A
  step that isn't `dh` itself (`sh -c 'dh … | jq'`) goes to the first
  top-level command its text names.
- Empty streams render as one line (`stdout: empty`), with nothing to expand.
  Non-empty streams show their line count. Typed keys less than 100 ms apart
  show as one input line.
- `report.md`: the same sections as `##` headings with the status mark and
  counts, not collapsed. Streams go in fenced blocks labeled `stdout`, `stderr`
  and `input`.

## Coverage

From `manifest.json`: every command path, every option (`-o, --output <format>` →
`-o`/`--output`), the global options, and the error codes.

- Aliases: every command name is its own target, so `dh exec` and
  `dh console exec` are each covered separately. Commands with the same leaf
  name, description, options and subcommand names are noted as aliases of each
  other in the report (the manifest doesn't mark them).
- A step counts when its `argv[0]` basename is `dh`. Global options and their
  values are skipped, the longest matching command path is chosen, and flags
  are matched by name (`--x=y` → `--x`). `-h`/`--help` counts as help.
  `-o json` counts as json; `-o silent` covers the one target
  `global --output silent` (silent output is shared by every command, through
  `result()` and `note()`) and no per-command mode; anything else is human.
- A flag counts toward the command that defines it: the step's command, or the
  nearest ancestor, since subcommands inherit options.
- Error codes: from JSON error objects on stderr. A step without one counts
  for a code only if its exit code belongs to that code alone (1, 3, 6), shown
  as "by exit code".
- Gaps: targets no step covered. Keys: `<command>`, `<command> human|json|help`,
  `<command> <--long-flag>`, `global <--long-flag>`, `global --output silent`, `code:<code>`.
- Waivers (`waivers.json`, `rec.ts waive <dir> <target> --reason <text>`): a
  target waives the gaps whose key equals it or starts with it plus a space.
  A waiver whose targets are all covered is stale;
  one matching no target is unknown. A deferral (`rec.ts defer`) matches the
  same way but leaves its gaps open, each with the reason.
- In the report, a deferred gap keeps its open style (orange or red) with an
  orange `deferred` link to the section's Deferred list (shown open, with
  reasons); section headers count it under gaps and as `N deferred`.
- `render` prints the open gaps one per line, each deferred one with
  `(deferred: <reason>)`, and exits 3 while any gap is open (deferred
  included) or any waiver or deferral is stale or unknown. The report shows gaps in the
  tables, not as a list.

## Checklist

- [x] `scripts/pty.ts`: openpty through FFI, with window size
- [x] `scripts/rec.ts`: `new`, `run`, `mark`, `render`
- [x] `scripts/terminal.ts`: headless replay, HTML serializer, plain text
- [x] `scripts/coverage.ts`
- [x] `scripts/report.ts`: HTML and Markdown
- [x] `SKILL.md`: when to use, procedure, safety
- [x] `@xterm/headless` dev dependency; `cli-runs/` in `.gitignore`
- [x] Example session over the commands that need no server
- [x] `new --dh build|installed|<path>`; session binary always first on `PATH`
- [x] `--pass-env`; no inherited `DH_*` variables
- [x] Coverage credits inherited flags to the defining command
- [x] Example session against a local Community server (docker)
- [x] `new --dh channel:<name>[@<version>]`
- [x] `suites/community.sh`: replayable Community suite, with a login section
- [x] `--send` types key by key; `--paste` writes one chunk
- [x] Empty streams shown as a line, not a collapsible section
- [x] Failures section first; coverage before the steps table
- [x] Codes inferred from unique exit codes; `-o silent` as one global target
- [x] Aliases covered separately, each name its own target
- [x] Report: collapsible section per top-level command and for error codes, with ✗/○/✓ status
- [x] Report: pass / fail / info toggles hide step panels and steps-table rows by verdict, and sections with no step left (HTML only)
- [x] Gaps and waivers; `render` exits 3 on unexplained gaps
- [x] `rec.ts defer`: open gaps with a reason, shown as `deferred` in the report
- [x] `rec.ts combine`: one report over separate sessions (Community, Enterprise), each re-runnable alone
- [x] `suites/community-servers.sh`, `suites/fake-enterprise.ts`; suite covers every Community-reachable gap
- [x] `tsconfig.json` includes `.agents/**/*.ts` (a bare `.agents` matched nothing)
- [x] `suites/enterprise.sh`: environment-only sign-in for consoles and defaults; `console_required`, `console_failed`, `console_not_ready`, `key_upload_failed`
- [x] Enterprise key-file flags (`--private-key-file`, `--copy-key`, `--operate-as` refused), from a key an unproxied login uploads; `suites/delete-key.ts` removes it
- [ ] Test plugin for `conflict`, `permission_denied`, `plugin_failed`

## Status and next steps

Last full runs (2026-12-18), channel `dh-23907-plugins`
(3.0.1-dh-23907-plugins.2): `suites/community.sh`, 122 steps, all pass
except the known paste finding; `suites/enterprise.sh` against the Enterprise test server, 39
steps, all pass except the first login, which fails behind `HTTPS_PROXY`
until DH-24873 merges. Combined: 25/25 commands, 42/42 flags, 20/23 error
codes, nothing waived; 3 open gaps, the plugin codes below, deferred, so
`combine` exits 3.

To resume:

```sh
export DH_PSK=cli-test-psk   # any value; the suite's servers use it
.agents/skills/dh-cli-harness/suites/community-servers.sh
REC=.agents/skills/dh-cli-harness/scripts/rec.ts
bun $REC new cli-runs/<date>-community --dh channel:dh-23907-plugins --pass-env DH_PSK
.agents/skills/dh-cli-harness/suites/community.sh cli-runs/<date>-community
bun $REC render cli-runs/<date>-community
# Enterprise: DH_CLI_TEST_ENT_SERVER, _USER, _PASSWORD, _USER2 and _PASSWORD2 set in the environment
bun $REC new cli-runs/<date>-enterprise --dh channel:dh-23907-plugins --pass-env DH_CLI_TEST_ENT_PASSWORD
.agents/skills/dh-cli-harness/suites/enterprise.sh cli-runs/<date>-enterprise
bun $REC combine cli-runs/<date>-combined cli-runs/<date>-community cli-runs/<date>-enterprise
```

Open:

1. **Enterprise environment:** the Enterprise test server, named by `DH_CLI_TEST_ENT_SERVER`.
   Credentials: `DH_CLI_TEST_ENT_SERVER`, `DH_CLI_TEST_ENT_USER`,
   `DH_CLI_TEST_ENT_PASSWORD`, `DH_CLI_TEST_ENT_USER2` and
   `DH_CLI_TEST_ENT_PASSWORD2` from the user's owner-only env file outside the
   repo (ask for its path; source it; never print it; pass the passwords with
   `--pass-env` or `--secret`). Exec and objects on an Enterprise worker
   aren't in the suite: the worker's own port (e.g. 24143) isn't reachable
   from this sandbox. `--operate-as` is covered only by a refusal; a
   successful one needs a user the test user may operate as.
2. **Plugin codes (3 gaps, deferred):** `conflict`, `permission_denied` and
   `plugin_failed` come only from plugins, and this `dh` registers only
   built-in ones: nothing reads `DH_CLI_PLUGIN_PACKAGES` or a worker's
   `js-plugins` yet. The fixture is ready: `suites/test-plugin/build.ts <dir>`
   builds a local package whose `test-fail` view (tables) fails with
   `--code conflict|permission_denied|plugin_failed|throw`. Once loading
   lands, add to `community.sh`: build it, then
   `dh object test-fail t --code <code> -o json` with `DH_CLI_PLUGIN_PACKAGES`
   set, and drop the deferrals.

Findings so far (dh, not the harness):

- **Key upload behind a proxy (DH-24873; auth-nodejs side DH-24860):** with
  `HTTPS_PROXY` set, password and SSO login sign in, then fail
  `key_upload_failed`, with no profile saved. G+ ACL write servers without
  Envoy speak only HTTP/2 (since DH-21265 undid DH-20834). `dh` runs Bun with
  `--experimental-http2-fetch` (`scripts/build.ts`), so the upload works
  without a proxy; but `fetch` takes it through `HTTPS_PROXY`, contrary to
  docs/AUTH.md ("the connection to the server itself doesn't use a proxy"),
  and HTTP/2 through the proxy fails. Fix: pass `auth-nodejs`'s
  `useNodeHttp2` (ignores the proxy), verified with alpha
  `2026.1.261217175552-gf369d63622` on the Enterprise test server behind the proxy. The suite's
  first login stays failing until it merges.
- **Deleting the key just supplied:** `login --private-key-file` with the key
  `dh` generated for that profile makes `dh` try to delete "the previous key",
  which is the same key; it's queued for the next sign-in when it fails.
- **Operate-as refusal:** a refused `--operate-as` reports `auth_failed` with
  "Challenge-response authentication failed", which doesn't name operate-as.

- **Misleading key-upload message (DH-24873):** `key_upload_failed` says
  "Could not reach …:9044" for any `fetch` error, though the server was reached.
- **Environment-only sign-in writes `config/consoles.json`** (console
  defaults and selection), while docs/AUTH.md says it signs in "without reading
  or writing the config directory".
- **Rejected create reported as unknown:** a create the server rejects outright
  (heap over the queue's capacity) reports `console_failed` with outcome
  `unknown` and a `console detail` recovery command for a console never created.
- **HTTP 403 for the worker's `dh-core.js`** is reported as `server_unsupported`
  ("Not a supported Deephaven server").
- **Another user's console becomes yours:** a console another user shares
  with you as viewer only is listed and marked ●; as the sole running console,
  an unqualified `dh exec` would run on it, and listing it records it as your
  selection. `dh` can't administer it (`console_forbidden` on delete).
- **Ambiguity with environment-only sign-in:** two users signed in through
  environment variables with one config directory both record a console; then
  `console delete <id>` stops as ambiguous before asking the server, with the
  hint "Use --profile with one of: " and an empty list.
- **Wording:** a refused delete says "While delete console …" and reports
  outcome `unknown` though the server refused outright.
- **UX question:** right after `console create --no-use`, `dh console` marks
  that console ● because it's the sole running one.
- **`internal` is more than "bug in dh":** docs/AUTH.md describes it as a bug
  to report, but `dh` also raises it on purpose for recoverable situations: a
  config file that isn't valid JSON (the suite's step), a config-lock
  timeout ("try again"), another `dh` installing a build during `channel use`
  (documented as `internal` in docs/CHANNELS.md), no home directory. Either
  broaden the docs or give these their own codes.
- **Error code:** an unreachable Enterprise gRPC endpoint reports `internal`
  (exit 1) "Response closed without trailers…" instead of `server_unreachable`
  (5) naming the host and port.
- **Paste into the server picker:** a paste ending in a newline (one chunk) is
  ignored, Enter included; the prompt waits forever. Typed keys work.
- **UX questions:** `--expect-user` and `--no-browser` (SSO-only) are accepted
  silently with PSK; "Re-authenticate a profile" asks "Which profile?" with one
  profile; the migrate picker pre-checks an entry it can't migrate.
- **Docs gaps:** an unknown `--profile` returns `usage` (2), but docs/AUTH.md
  doesn't say which code applies; for a remote `http://` legacy entry, migrate
  says "Refusing to load client code over plain HTTP", while the docs' example
  shows "can't reach … (fetch failed)".
- **By design, not bugs:** script `print()` output isn't shown (plans/exec.md);
  script errors include the full Java stack trace until
  plans/exec-traceback.md lands; `logout --all` keeps server records, so login
  offers them in a picker.

## Validation

- [x] `bun run check` passes
- [x] `rec.ts run` on `bash -c '[ -t 0 ] && [ -t 1 ] && [ -t 2 ] && echo tty; echo e >&2; stty size'` prints `tty` on out, `e` on err, and the session size
- [x] `--pipe` on the same command: no `tty` line
- [x] `dh auth status -o json` records a JSON error on err with exit 4; coverage shows `auth_required` seen
- [x] `--wait-for`/`--send` drives a prompt to completion (`dh auth logout` or similar)
- [x] `--secret` value never appears in `steps/`, `report.*`
- [ ] `report.html` opens with colored terminal panels and a stderr border; `report.md` has a stdout/stderr block per step

## Relevant Files

- `.agents/skills/dh-cli-harness/SKILL.md`
- `.agents/skills/dh-cli-harness/scripts/{rec,record,pty,session,terminal,coverage,report}.ts`
- `.agents/skills/dh-cli-harness/suites/community.sh`, `community-servers.sh`, `fake-enterprise.ts`, `enterprise.sh`, `share-console.ts`, `delete-key.ts`, `test-plugin/index.ts`, `test-plugin/build.ts`
- `package.json`, `bun.lock`
- `.gitignore`
- `tsconfig.json` (includes `.agents/**/*.ts`)
