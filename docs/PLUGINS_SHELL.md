# Shell Plugins

Shell plugins add commands that run the tools of a Deephaven Enterprise
install on the same machine as `dh`. For example, `dh etcd status` runs the
install's `deephaven etcd status`, and `dh ctl intraday truncate` runs
`dhctl intraday truncate`.

Each install ships the plugins for its own tools, so the commands match the
tools it has. There's nothing to install in `dh`.

How plugins are defined and loaded is documented in
[Shell plugins design](PLUGINS_SHELL_DESIGN.md). `dh plugin` lists them, with
source `shell`, as documented in [Plugins](PLUGINS.md#managing-plugins).

## Where plugins come from

`dh` uses the plugins of one install, the first it finds:

1. `DH_INSTALL_DIR`, if it's set, as sourcing the install's `bin/dh_env`
   does. `dh` then looks nowhere else.
2. The install whose `bin/` holds the `deephaven` command on your `PATH`.
3. `~/deephaven/current`, where Deephaven's deployment puts the active
   release.
4. `/usr/illumon/latest`, for releases before the `deephaven` command.

Steps 2 to 4 skip an install that has no plugins. On a machine without an
install, there are no shell plugin commands.

## Running plugin commands

A plugin command runs the tool on this machine, as you, with your terminal.
Pipes and the tool's own prompts work as they do when you run the tool
directly. The tool's own credential flags, such as `dhctl`'s `--key`, pass
through like any other argument.

After the command, every argument goes to the tool, except:

| Argument | Effect |
| --- | --- |
| `-h`, `--help` | Show `dh`'s help for the command; the tool doesn't run |
| `-o json`, `-o human` | `dh`'s output format. Any other `-o` value, such as `-o out.csv`, goes to the tool |
| `--` | Everything after it goes to the tool: `dh etcd -- --help` shows `deephaven etcd`'s own help |

`--profile` and `--no-prompt` go to the tool. Before the command, as in
`dh --profile p etcd …`, they're an error.

The tool's output prints as it happens, with or without `-o json`, which
only makes `dh`'s own errors JSON. For JSON from the tool, use its own flag,
such as `dh node status --json`.

## Errors

| Exit | Code | Meaning | What to do |
| --- | --- | --- | --- |
| 2 | `usage` | `--profile`, `--no-prompt` or `--no-input` came before a plugin command | Drop it, or put it after the command to pass it to the tool |
| 3 | `cancelled` | You pressed Ctrl-C while the tool ran | — |
| 6 | `tool_failed` | The tool exited with a non-zero status, or was stopped by a signal. The message names the status; with `-o json`, the error has `status` or `signal` | Read the tool's output above |
| 6 | `tool_unavailable` | The tool doesn't exist in the install, or can't be run | Check that the install is complete |

With `-o json`, the error is the last line of standard error, after anything
the tool wrote there:

```json
{"type":"error","error":"deephaven exited with status 1","code":"tool_failed","exit":6,"command":"etcd","status":1}
```

## Environment variables

| Variable | Effect |
| --- | --- |
| `DH_INSTALL_DIR` | The Deephaven install to use plugins from, instead of looking for one. It's the product's own variable, with the same meaning |
