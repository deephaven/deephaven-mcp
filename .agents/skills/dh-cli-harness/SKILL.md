---
name: dh-cli-harness
description:
  "Deterministic harness for the dh CLI: records runs in real terminals
  (input, stdout, stderr, exit codes, timings) into terminal-style HTML and
  Markdown reports, runs the regression suites against local servers, and
  checks coverage of the whole command surface. Invoke only when asked by
  name. To verify a PR or triage a bug against a configured profile, use
  dh-cli-testing instead."
disable-model-invocation: true
---

# dh CLI harness

`scripts/rec.ts` runs each command in a real pseudo-terminal and records it.
stdin and stdout share one PTY, and stderr gets a second one, so `dh` sees a
terminal on every fd and the streams stay apart. A session renders to:

- `report.html`: self-contained. One collapsed section per top-level command
  (`dh auth`, `dh exec`, …) and one for error codes, each marked ✗ (a step
  failed), ○ (open gaps) or ✓, with its coverage, gaps and steps inside. Each
  step shows the terminal as it looked, with lines written to stderr marked in
  red. Anchors are `#step-N`; following one opens its section. The pass /
  fail / info counts at the top toggle steps by verdict, hiding sections left
  with none; a link to a hidden step clears the filter.
- `report.md`: the same sections and transcript as text, with stdout, stderr
  and input in separate blocks, for tickets.
- `steps/NNN.json` (raw events with ms timings) and `steps/NNN.cast` (asciicast v2,
  for `asciinema play`).

Every step runs the session's own `dh` (`<session>/bin/dh`, first on `PATH`),
with its own `HOME` and `DH_CLI_CONFIG_DIR` inside the session and
`DH_CLI_AUTO_UPDATE=off`. None of the recorder's `DH_*` variables pass through.
The user's profiles and install are never touched.

`new --dh` picks which `dh` the session runs:

| `--dh` | Session binary |
| --- | --- |
| `build` (default) | Compiled from the working tree (about 1 s). Tests this branch, and records `git describe --dirty`. |
| `channel:<name>[@<version>]` | Installed from a release channel with the repo's `install.sh`, as a user gets it. Branch builds are published to channels such as `dh-23907-plugins`. Best for tickets: anyone can reproduce it. |
| `installed` | A copy of the `dh` on `PATH`, with its `dh.meta`. |
| `<path>` | A copy of that binary. |

The manifest, and so the coverage, comes from the session's binary. A command
added on a branch shows up only with `build` or that branch's channel.

## Commands

From the repo root (run `bun install` once):

```sh
REC=.agents/skills/dh-cli-harness/scripts/rec.ts
export DH_PSK=…   # credentials live only in the recorder's environment
bun $REC new cli-runs/2026-12-17-auth --title "dh auth: login and status" --pass-env DH_PSK
bun $REC run cli-runs/2026-12-17-auth --title "status, no profile" --want-exit 4 -- dh auth status -o json
bun $REC mark cli-runs/2026-12-17-auth 1 --verdict fail --note "docs/AUTH.md says …"
bun $REC waive cli-runs/2026-12-17-auth code:internal --reason "…"
bun $REC render cli-runs/2026-12-17-auth   # exits 3 while a gap is unexplained
```

`run` prints the step's exit code, timings and plain stdout and stderr, so you
can judge the result without opening the report. Its options:

| Option | Use |
| --- | --- |
| `--title`, `--note` | Heading, and what you expected and why (cite the doc). |
| `--want-exit <n>` | Expected exit code: the verdict becomes pass or fail. Without it, the verdict is info. |
| `--pipe` | Pipes instead of a terminal: what scripts and agents see. stdin is `/dev/null`. |
| `--stdin <text>`, `--stdin-file <path>` | stdin content, with `--pipe` only. |
| `--wait-for <regex>` | Wait until stdout and stderr (ANSI stripped) match, then until output is quiet for 150 ms. |
| `--send <keys>` | Type into the terminal, one key every 20 ms (an escape sequence is one key). Escapes: `\r \n \t \e \xNN`. Enter is `\r`, Ctrl-C `\x03`, Down `\e[B`. |
| `--paste <text>` | Write `text` in one chunk, as a paste arrives. Prompts read a chunk as one input, so use `--send` for keystrokes. |
| `--sleep <ms>`, `--signal <INT\|TERM…>` | Pause, or signal the process. |
| `--env K=V`, `--secret K=V`, `--redact <text>` | Add env vars. `--secret` also redacts the value everywhere. |
| `--pass-env NAME` | Copy `NAME` from the recorder's environment and redact its value. On `new`, it applies to every step; only the name is stored. |
| `--timeout <s>` | Default 120. On timeout: SIGTERM, then SIGKILL. |

`--wait-for`, `--send`, `--sleep` and `--signal` run in the order given. An
action still pending when the process exits makes the step fail, with a
`recorder:` note. Option values may start with a dash
(`--title "--profile unknown"`).

## Procedure

1. **Create a session** in `cli-runs/<date>-<topic>/` (git-ignored). The
   session saves `manifest.json` from `dh agents -o json`: that file defines
   the surface.
2. **Plan from the manifest and the docs.** For each command in scope, read
   its `--help`, the docs under `docs/` (`docs/AUTH.md`, `docs/CONSOLE.md`,
   `docs/CHANNELS.md`, …) and the error table in `dh agents`. Cover:
   - `--help`
   - the success path, in human output and in `-o json`
   - the same command with `--pipe` and with `--no-prompt`, if it prompts
   - each documented error code you can trigger, in `-o json`. Coverage reads
     codes from JSON error objects on stderr; a human-mode step counts only
     when its exit code belongs to one error code (1, 3, 6).
   - each flag
3. **Record one step per behavior.** Give each a `--title` and a `--note` with
   the expectation and its source. Add `--want-exit` whenever the docs fix the
   exit code.
4. **Judge each result as it comes in.** Check exit code and error `code`
   against the error table, check JSON goes to the documented stream, and
   check the wording against help and docs. When a result differs from the
   docs, `mark` the step `fail` with a note quoting the doc. When your
   expectation was wrong but the behavior is defensible, `mark` it `info` and
   say why.
5. **Render until no gap is unexplained.** `render` lists every target no step
   covered: a command, a command's human / json / help run, a flag, a global
   option, an error code. It exits 3 while any is neither covered nor waived.
   For each gap, add a step. Waive only what can't be exercised, with the
   reason: `rec.ts waive <session> <target> --reason "…"`. A target is a gap's
   key as `render` prints it (`dh auth login --ca-cert`, `code:auth_expired`);
   a command waives its modes and flags too. Missing server access is not a
   reason: ask the user for it. A gap that will be covered once something
   lands (a dh feature, a fix) is deferred, not waived:
   `rec.ts defer <session> <target> --reason "…"` keeps it open (it still
   counts, and `render` still exits 3) and shows the reason beside it.
   `render` also flags a waiver or deferral that is now covered (stale) or
   names nothing (unknown).
   Keep one session per server or suite, so each can be re-run alone, and
   `combine` them for the whole picture:
   `rec.ts combine <out> [<name>=]<session>...` writes one `report.html` and
   `report.md` whose coverage and waivers merge every session's. Steps keep
   their session's name and number (`community #12`, anchor
   `#community-step-12`). The name defaults to the directory's minus a
   leading date. The sessions must share `manifest.json` (the same `dh`), and
   `combine` exits 3 on unexplained gaps like `render`.
6. **Report** to the user:
   - pass/fail counts
   - each failure, with its step anchor and a one-line description
   - the gaps still open and what each needs, and each waiver's reason
   - the paths to `report.html` and `report.md`

## Interaction recipes

- **Prompt:** `--wait-for 'log in to' --send 'dhe.example.com\r'`.
  Prompts are drawn on stderr. A prompt's answer can depend on saved state (a
  known server turns the question into a picker; an existing profile turns
  `dh auth login` into a menu), so `--wait-for` each question before answering.
- **Menu:** `--wait-for 'What would you like to do' --send '\e[B\e[B\r'`.
- **Cancel a prompt:** `--wait-for '…' --send '\x03'`. Ink reads Ctrl-C itself in
  raw mode; expect `cancelled`, exit 3.
- **Interrupt a running command:** `--sleep 500 --signal INT`. The child has
  no controlling terminal, so `\x03` outside raw mode is only echoed.
- **Password from stdin:**
  `--pipe --stdin "$PW" --redact "$PW" -- dh auth login … --password-stdin`.
- **Credential from env:** `--pass-env DH_PSK -- dh auth login … --psk-env DH_PSK`.
  The profile keeps the variable's name, not its value, so every later step
  needs it too: pass it on `new`.
- **Shell pipelines:** `-- sh -c 'dh … | jq .'`. Coverage counts only steps
  whose command is `dh` itself.

## Servers

`suites/community-servers.sh` (needs `DH_PSK`) starts three Community
containers, replacing any from an earlier run:

| Container | Address | Sign-in |
| --- | --- | --- |
| `dh-cli-test-community` | `localhost:10000` | PSK |
| `dh-cli-test-anon` | `localhost:10001` | anonymous |
| `dh-cli-test-tls` | `https://localhost:10443` | PSK over TLS, certificate from `tests/fixtures/tls` (`--ca-cert tests/fixtures/tls/ca.pem`) |

The suite also starts and removes `dh-cli-test-expire` (`127.0.0.1:10002`) to
change a server's key under a saved profile, and `suites/fake-enterprise.ts`,
which serves `/iris/connection.json` and nothing else.

Enterprise needs a server and credentials from the user: an owner-only env
file outside the repo, wherever the user keeps it (ask for its path). The
suites read only these variables:

```sh
export DH_CLI_TEST_ENT_SERVER=dhe.example.com:8123
export DH_CLI_TEST_ENT_USER=…
export DH_CLI_TEST_ENT_PASSWORD=…
# A second, ordinary user who shares a console with the first (console_forbidden)
export DH_CLI_TEST_ENT_USER2=…
export DH_CLI_TEST_ENT_PASSWORD2=…
```

Source it, never print it, and pass the password with
`--pass-env DH_CLI_TEST_ENT_PASSWORD`. `dh` never reads these variables; the
`TEST` prefix keeps them apart from the ones it does read. A password login
uploads a key for this computer, which then covers `--private-key-file` and
`--copy-key`. `dh` reaches an
Enterprise server's gRPC ports (auth, controller, configuration, workers)
directly, not through `HTTPS_PROXY` (docs/AUTH.md), so a sandbox that only has
a proxy can't sign in there.

## Suites

`suites/community.sh <session>` records the Community suite, about 120 steps:
no-profile errors, the first login's legacy migration, `auth migrate`, `--help`
for every command in the manifest, `exec` and `object` through both entry
points, console limits on Community, profiles, every login path Community has
(interactive, picker, menu, PSK, anonymous, TLS, flags), set-up errors
(`credential_unavailable`, `server_unsupported`, `auth_expired`), and `channel
use`. Its deferrals are at the top.

```sh
export DH_PSK=…
.agents/skills/dh-cli-harness/suites/community-servers.sh
bun $REC new <session> --dh channel:<name> --pass-env DH_PSK
.agents/skills/dh-cli-harness/suites/community.sh <session>
bun $REC render <session>
```

`suites/enterprise.sh <session>` records the Enterprise suite against a real
server: the password login, then environment-only sign-in for console
defaults, every `console create` flag, and `console_required`,
`console_failed` and `console_not_ready` (it fills a 2048 MB temporary queue
so a console waits queued), and `console_forbidden`: the second user creates
a console, `suites/share-console.ts` shares it with the first as viewer only
(`dh` can't), and the first tries to delete it. Each user gets its own config
directory. Then the key-file logins (`--private-key-file`, `--copy-key`,
a refused `--operate-as`) with a key an unproxied password login uploads;
`suites/delete-key.ts` deletes that key on the server, since `dh` never
deletes a supplied key. The first login stays failing behind `HTTPS_PROXY`
until DH-24873 merges. It deletes every console it creates. Run it on
the same `dh` as the Community session, then `combine` the two.

```sh
export DH_CLI_TEST_ENT_SERVER=… DH_CLI_TEST_ENT_USER=… DH_CLI_TEST_ENT_PASSWORD=… \
  DH_CLI_TEST_ENT_USER2=… DH_CLI_TEST_ENT_PASSWORD2=…
bun $REC new <session> --dh channel:<name> --pass-env DH_CLI_TEST_ENT_PASSWORD
.agents/skills/dh-cli-harness/suites/enterprise.sh <session>
bun $REC combine <out> community=<community-session> enterprise=<session>
```

Add a step when a ticket's repro is worth keeping; add a waiver only with a
reason.

## Rules

- **Secrets.** Pass every credential with `--pass-env`, `--secret` or `--redact`. Before
  sharing a report, run `grep -rF "<secret>" <session>/report.* <session>/steps`
  and confirm it prints nothing. Share `report.html` and `report.md`, never the
  whole session: `config/` holds the profiles `dh` saved, credentials included.
  A `combine` output directory holds only the two reports.
- **Installs.** `dh channel use` replaces the binary it runs as. That is always
  the session's copy, never the user's install.
- **Servers.** Create, delete and logout steps only against servers and
  profiles the user named for testing. Credentials come from the user. A
  server you can't reach is a coverage gap to report, not something to work
  around.
- **Steps are the record.** Don't edit `steps/*.json` by hand; use `mark`.
  To redo a step, record a new one and `mark` the old one `info` with a note.
