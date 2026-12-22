# Shell plugins: implementation plan

Working notes on how the implementation is sliced. Nothing here is contract:
behavior and acceptance criteria are in
[Shell plugins design](../docs/PLUGINS_SHELL_DESIGN.md) and the user docs it
links. If this plan and those disagree, they win.

## Stack

| # | Scope | Delivers | PR |
| --- | --- | --- | --- |
| 0 | `DH_CLI_` variable names (branch `bmingles_DH-23907_cli-env-prefix`) | Prerequisite: `dh` stops using `DH_INSTALL_DIR` and `DH_CONFIG_DIR` | |
| 1 | Specs, finding the install, running, help and `dh agents` | `spec-1`–`spec-4`, `spec-6`, `spec-7`, `exec-1`–`exec-8` | |
| 2 | Shell plugins in `dh plugin` | `spec-5` | |
| 3 | Iris, sanluis (branch `bmingles_DH-24884_cli-shell-extensions-sanluis`): `dh-cli/shell/deephaven.json`, copied into the tarball's `dh-cli/shell/` | `exec-9`; DH-24884 | |
| 4 | Iris, gplus: `dh-cli/shell/ctl.json` and a spec for `dhconfig`, copied into `/usr/illumon/latest/dh-cli/shell/` | Its own Jira | |

PR 2 needs `dh plugin`, which TypeScript plugins PR 4 adds; if shell PR 2
comes first, it adds `dh plugin` with only the shell entries. PR 2 also adds
`commands` to every entry, `[]` for TypeScript packages. Each PR
description lists the IDs it delivers and the tests that prove them. When a
PR merges, link it in the PR column.

## Notes

- **Code:** `src/actions/plugins/shell/` (spec checks, loading, running),
  registered from `src/main.ts` before parsing, as the root's commands.
- **Argument routing:** commander can't route per command.
  `passThroughOptions` sends `-o` to the tool too and needs
  `enablePositionalOptions` on the root, which breaks `dh auth status -o json`.
  Rewrite `process.argv` before parsing instead: for a plugin leaf, move
  every argument but `dh`'s behind one `--`, folding in the user's first `--`.
  `formatFromArgs` in `src/main.ts` already reads `-o` in every spelling.
- **Declared options** are help text, not commander `Option`s, which would
  consume the tool's arguments. Commander can't spell Commons CLI's
  multi-letter short flags (`-pf`, `-user`), so render the flags string as
  given in help and `dh agents`.
- **Leaf commands** take a variadic `[args...]`, call
  `allowUnknownOption()`, and skip `registerCommand`'s extra-argument check.
- **Declared arguments** don't replace that variadic, which still receives
  everything. Show them with `.usage()` and an "Arguments:" help section, and
  have `describeCommand` in `src/commands/agents.ts` take a plugin leaf's
  declared list, rendered `<name>`/`[name]` as today, instead of
  `registeredArguments`.
- **Running:** `Bun.spawn([tool, ...argv, ...args])` with
  `stdio: ["inherit", "inherit", "inherit"]`. `ENOENT` and `EACCES` from the
  spawn are `tool_unavailable`.
- **Errors:** add `status` and `signal` to `optionalErrorFields` in
  `src/commands/agents.ts`. Each leaf's "Errors:" section is help text added
  after the options, its rows built from `ERROR_CODES` as `dh agents` builds
  its own, so the two can't drift.
- **Signals:** keep the tool in `dh`'s process group so it can read the
  terminal. A terminal Ctrl-C reaches both; while the tool runs, `dh` doesn't
  forward `SIGINT`, records that it arrived, waits, and ends as `cancelled`.
  Forward `SIGTERM` and `SIGHUP`.
- **Test tool:** a small script in `tests/fixtures/` that prints its argv
  as JSON, echoes stdin, and exits or kills itself as its first argument
  says.
- **Prototype code** to start from, on `bmingles_v3_noun_verb_extensions`:
  `src/cli/plugin-args.ts` (routing), `src/actions/plugins/run.ts` and
  `spec.ts`, and the spec-to-command conversion in
  `src/commands/plugin/tool.ts`. Drop its `nouns`, `tool.runAs`, `exec`,
  SSH, cache and bundle-manifest code; none of it is in the design.
- **Candidates** for later designs, from the prototype: running over SSH
  (from a laptop, with plugins copied from the cluster); `tool.runAs`, to
  `sudo` to a service account named in `cluster.cnf` unless the user passes
  credential flags; `json` and `csv` tool output; scaffolding specs from a
  tool's `--help` (`cli-plugin-kit scaffold`).
- **The node tool** is `director/cli` on Iris `rc/sanluis` (DH-22489), a
  picocli program started by `bin/deephaven`. Its install has no fixed place:
  `bin/dh_dirs` sets `DH_INSTALL_DIR` to the parent of the script's `bin/`,
  following symlinks, and Ansible's deployment extracts each release under
  `~<dh_user>/deephaven/` with a `current` link. `dhctl`, `dhconfig`,
  `iriscat` and `crcat` are in the same `bin/` there.
- **Iris layout:** specs live in `dh-cli/shell/` at the Iris repo root, the
  same path on gplus and sanluis, with no Gradle project, so spec changes
  merge forward without conflicts. Each release's
  `distributions/tar/build.gradle` copies them with one line, written
  separately on each branch (the file differs between them, so the gplus line
  conflicts once when merged forward; keep sanluis's):
  - gplus: `from(rootProject.file("dh-cli/shell")) { into "${usrIllumonDbDir}/dh-cli/shell" }`
  - sanluis: `from(rootProject.file("dh-cli/shell")) { into "dh-cli/shell" }`

  Both put them at `dh-cli/shell/` under the install root, so `dh` checks one
  path and `bin/<tool>` resolves on both.
- **Iris PR 3** adds `deephaven.json`, written by hand from the tool's
  picocli command classes. It maps every leaf, with its arguments and options,
  and gives `[]` for a leaf that takes no arguments. Its top-level commands
  on `rc/sanluis` are `systemd`, `keys`, `tls`, `etcd`, `node`, `cluster`,
  `preflight` and `coreplus`; none clash with `dh`'s built-ins (`auth`, `console`, `agents`,
  and `object` and `plugin` from TypeScript plugins).
  `DhShellSpecTest` in `director/cli` checks it against
  `DeephavenCli.commandLine()`: every leaf's `argv` names a command, its
  arguments and options match the command's visible ones, and every command
  has a leaf. A changed, added or removed command or option fails the Iris
  build until the spec follows. `director/cli/build.gradle` passes the spec's
  path to the test as the system property `deephaven.dhShellSpec`.
- **Iris PR 4** comes after the node tool works end to end. On gplus the
  tools run as `irisadmin`, so it may bring back `tool.runAs`.
