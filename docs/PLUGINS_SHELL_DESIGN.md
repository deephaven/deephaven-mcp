# Shell plugins design

Shell plugins add commands to `dh` that run a command line tool from the
Deephaven install on the same machine. A plugin maps `dh` commands to the
tool's commands in either of two ways:

- **As top-level commands:** the tool's commands read as `dh`'s own, so
  `dh etcd status` runs `deephaven etcd status`.
- **Under one new command:** `dh ctl intraday truncate` runs
  `dhctl intraday truncate`.

A plugin is one JSON file, its spec. Deephaven Enterprise ships the specs for
its tools inside the install, beside the tools, so the commands always match
the tools that install has.

Commands and output are documented in [Shell Plugins](PLUGINS_SHELL.md) and
[Plugins](PLUGINS.md).

## Overview

```mermaid
flowchart LR
  subgraph specs["Install: dh-cli/shell/"]
    direction TB
    nodespec["deephaven.json (spec)"]
    ctlspec["ctl.json (spec)"]
  end
  subgraph dh["dh CLI"]
    reg["Registry"]
    help["Help and dh agents"]
    runner["Runner"]
  end
  subgraph tools["Install: bin/"]
    direction TB
    node["deephaven"]
    dhctl["dhctl"]
  end
  nodespec --> reg
  ctlspec --> reg
  reg --> help
  reg --> runner
  runner -- "argv" --> node
  runner -- "argv" --> dhctl
```

| Term | Meaning |
| --- | --- |
| **Install** | The Deephaven Enterprise install `dh` reads plugins from: the directory holding `bin/` and `dh-cli/shell/` |
| **Plugin** | One spec file in the install's `dh-cli/shell/`. Its name is the file name without `.json` |
| **Spec** | JSON that names a tool and lists the `dh` commands that run it |
| **Tool** | The executable a plugin runs, such as the install's `bin/deephaven` |
| **Group** | A command with subcommands, such as `dh node` |
| **Leaf** | A command that runs the tool with its `argv`, then the user's arguments |

## Decisions

- A plugin is data, not code. `dh` builds help, `dh agents` and errors from
  the spec, and runs nothing but the tool.
- Specs ship inside the install and name their tool relative to it, so a spec
  works wherever the install was extracted.
- `dh` finds the install from `DH_INSTALL_DIR`, else from where the
  `deephaven` command is, as the product's own scripts do, else from the
  usual install locations.
- The tool runs on this machine as the user running `dh`, without a shell,
  with `dh`'s standard input, output and error, so pipes and prompts work as
  they do when running the tool directly. A tool's own credential flags pass
  through like any other argument.
- A plugin command's output is the tool's own. `-o json` only makes `dh`'s
  errors JSON; for structured output, use the tool's own flag, such as
  `deephaven node status --json`.
- After the command, every argument goes to the tool except `-h`/`--help`,
  `-o json`/`-o human` and the first `--`. Declared options and arguments
  only document the tool's; `dh` doesn't parse them.
- One spec shape covers both mappings: a spec's `commands` are `dh`'s
  top-level commands. Mapping under one command is a spec with one group.
- A leaf's `argv` can name a whole group of the tool, as `dh etcd` does for
  `deephaven etcd`, so a spec lists only the commands it wants to document.
- Built-in commands keep their names. When two plugins define the same
  top-level command, neither is used. A plugin is used whole or not at all.
- `dh` reads specs on every run and caches nothing, so a changed spec or an
  upgraded install takes effect on the next command.
- A tool that fails exits `dh` with 6 (`tool_failed`), not the tool's own
  status, which would collide with `dh`'s exit codes. The message and the
  error object carry the tool's status, and each leaf's help says so.

## Spec

The `deephaven` node tool's spec maps its commands as top-level commands.
This is part of it, with the descriptions from the tool's help. `dh node list`
and `dh node join` run `deephaven node list` and `deephaven node join`,
`dh systemd status` documents the service it takes, and `dh etcd` and `dh tls`
pass any subcommand through to `deephaven etcd` and `deephaven tls`:

```json
{
  "apiVersion": 1,
  "tool": "bin/deephaven",
  "commands": [
    {
      "name": "node",
      "description": "Create, list, revoke or join Deephaven cluster nodes, and show or set this node's properties.",
      "commands": [
        { "name": "list", "description": "List the nodes of the cluster.", "argv": ["node", "list"], "arguments": [] },
        { "name": "join", "description": "Join this node to an existing cluster.", "argv": ["node", "join"], "arguments": [] }
      ]
    },
    {
      "name": "systemd",
      "description": "Run this node's services under the systemd user manager.",
      "commands": [
        {
          "name": "status",
          "description": "Show status of every Deephaven unit, or of one service.",
          "argv": ["systemd", "status"],
          "arguments": [
            { "name": "service", "description": "One service: director, dis, las, tdcp, tailer1 or etcd." }
          ]
        }
      ]
    },
    {
      "name": "etcd",
      "description": "Bootstrap and inspect the configuration store; run etcd for development.",
      "argv": ["etcd"]
    },
    {
      "name": "tls",
      "description": "Update or show this node's TLS certificate.",
      "argv": ["tls"]
    }
  ]
}
```

`dhctl`'s spec maps its commands under `dh ctl`. This is part of it, with two
of its eight leaves:

```json
{
  "apiVersion": 1,
  "tool": "bin/dhctl",
  "commands": [
    {
      "name": "ctl",
      "description": "Manage intraday partitions and historical metadata indexes.",
      "commands": [
        {
          "name": "intraday",
          "description": "Truncate, delete or rescan intraday partitions on the Data Import Servers.",
          "commands": [
            {
              "name": "truncate",
              "description": "Remove a partition's data and stop further ingestion.",
              "argv": ["intraday", "truncate"],
              "options": [
                { "flags": "-d, --dry-run", "description": "Print what would be done without doing it." },
                { "flags": "-part, --partitions <arg>", "description": "Partitions to act on, as namespace.tableName.columnPartition." }
              ]
            }
          ]
        },
        {
          "name": "metadata",
          "description": "List, validate or rebuild historical metadata indexes (.tlmi files).",
          "commands": [
            {
              "name": "list",
              "description": "List the metadata snapshots of the given namespaces and tables.",
              "argv": ["metadata", "list"],
              "options": [
                { "flags": "-t, --table-name <arg>", "description": "Tables, as namespace.tableName." }
              ]
            }
          ]
        }
      ]
    }
  ]
}
```

```ts
interface Spec {
  apiVersion: 1;              // plugin API version
  tool: string;               // the executable, relative to the install
  commands: Command[];        // dh's top-level commands
}

type Command = Group | Leaf;

interface Group {
  name: string;
  description: string;
  commands: Command[];        // subcommands; at least one
}

interface Leaf {
  name: string;
  description: string;
  argv: string[];             // the tool's arguments, before the user's

  arguments?: Argument[];     // shown in help and dh agents; without it, args...
  options?: Option[];         // shown in help and dh agents
}

interface Argument {
  name: string;               // such as "service", or "args..." for several
  description: string;

  required?: boolean;         // false when left out
}

interface Option {
  flags: string;              // as the tool spells them, such as "-part, --partitions <arg>"
  description: string;
}
```

### Spec rules

- **File:** each `*.json` file directly in the install's `dh-cli/shell/` is
  one plugin. Other files and subdirectories are ignored.
- **`tool`:** a relative path that stays inside the install once resolved
  against it, such as `bin/deephaven`; `dh` doesn't search `PATH`. Whether the
  tool exists is checked when a command runs, not when the spec loads.
- **Names:** lowercase letters, digits and `-`, starting with a letter
  (`^[a-z][a-z0-9-]*$`), and unique among siblings.
- **Commands:** each has either `commands` or `argv`, never both. `argv` can
  be empty, so a tool without subcommands maps to one leaf:
  `{ "name": "iriscat", "description": "…", "argv": [] }` makes
  `dh iriscat <args>` run `iriscat <args>`.
- **Arguments:** a leaf without `arguments` shows one optional argument,
  `args...`; `"arguments": []` shows none. Names follow the command name
  rule, and only the last can end with `...`. A required argument can't
  follow an optional one. Either way, `dh` passes every argument through.
- **Options:** can't declare `-h` or `--help`, which `dh` keeps.
- **Versions:** an `apiVersion` other than `1` makes the plugin
  `unsupported`. Fields `dh` doesn't know are ignored.
- **Problems** make the plugin `invalid`, with the reason
  `<location>: <problem>`, where `<location>` is the field (such as `tool`) or
  the command (such as `ctl intraday truncate`). A command without a usable
  name is its parent's path and its 0-based index, such as
  `ctl intraday commands[1]`, or `commands[0]` at the top level. The messages
  are listed in [acceptance criteria](#loading-specs).

## Loading

On every run, before reading its arguments, `dh`:

1. Finds the install:
   - `DH_INSTALL_DIR`, if it's set. `dh` then looks nowhere else.
   - Otherwise, the first of these that has a `dh-cli/shell/` directory:
     1. The directory above the one holding `deephaven`, found on `PATH`,
        after following symlinks, as the product's scripts find their install
        from their own location.
     2. `~/deephaven/current`, where Deephaven's deployment puts the active
        release.
     3. `/usr/illumon/latest`, where Deephaven Enterprise releases before the
        `deephaven` command are installed.
2. Reads and checks each spec in the install's `dh-cli/shell/`.
3. Registers the commands of each plugin that's valid and has no conflict.

- **No install,** or one without `dh-cli/shell/`, means no shell plugins. It
  isn't an error.
- **Conflicts:** a plugin that defines a top-level command with the name of a
  built-in command isn't used. When two plugins define the same top-level
  command, neither is used. Either way the whole plugin is turned off, other
  commands included, and listed as `conflict`.
- **Unusable plugins** add no commands and print nothing when other commands
  run. `dh plugin` lists them with the reason.

## Running a command

What happens for `dh etcd status -o json` with the install at
`~/deephaven/current`:

```mermaid
sequenceDiagram
  participant U as User
  participant D as dh
  participant S as Install: dh-cli/shell/
  participant T as Install: bin/deephaven
  U->>D: dh etcd status -o json
  Note over D,T: Finding the install: DH_INSTALL_DIR is unset and deephaven isn't on PATH,<br/>so dh uses ~/deephaven/current, which has dh-cli/shell/
  D->>S: read *.json
  S-->>D: deephaven.json, ctl.json
  Note over D,T: etcd: a leaf of the deephaven plugin, with argv etcd.<br/>-o json is dh's; status goes to the tool
  D->>T: ~/deephaven/current/bin/deephaven etcd status
  T-->>U: stdout and stderr, as the tool prints them
  T-->>D: exit status 0
  D-->>U: exit status 0
```

- **Arguments:** the tool runs as `[tool, ...argv, ...user arguments]`, with
  `tool` resolved against the install, started directly, not through a shell,
  so arguments reach it unchanged. It inherits `dh`'s working directory and
  environment.
- **Which arguments are `dh`'s,** after the command:
  - `-h` and `--help`, which show `dh`'s help for the command without running
    the tool.
  - `-o`/`--output` with the value `json` or `human`, in any spelling
    (`-o json`, `-ojson`, `--output json`, `--output=json`). With any other
    value, such as `-o out.csv`, it goes to the tool.
  - The first `--`, which `dh` drops. Everything after it goes to the tool,
    so `dh etcd -- --help` shows `deephaven etcd`'s own help. To pass a `--`
    to the tool, type `-- --`.
  - Everything else goes to the tool, including `--profile` and
    `--no-prompt`.
- **Before the command,** `--profile`, `--no-prompt` and `--no-input` fail as
  `usage`: `<flag> doesn't apply to dh <command>`. `-o` works there as for
  any command.
- **Input and output:** the tool shares `dh`'s standard input, output and
  error, with or without `-o json`. `dh` prints nothing on success; on
  failure, its error comes after everything the tool wrote.
- **Exit:** status 0 exits 0. Otherwise `dh` fails with an error, as JSON on
  standard error with `-o json`. `<tool>` is the resolved path:
  - non-zero status: `tool_failed` (6),
    `<tool file name> exited with status <n>`, and in the error object
    `"status": <n>`
  - stopped by a signal: `tool_failed` (6),
    `<tool file name> was stopped by <signal>`, and in the error object
    `"signal": "<signal>"`, such as `"SIGKILL"`
  - the tool doesn't exist: `tool_unavailable` (6), `<tool> doesn't exist`
  - the tool can't be run: `tool_unavailable` (6), `<tool> isn't executable`
- **Ctrl-C** reaches the tool once, as it would when running it directly.
  `dh` waits for the tool to exit, then exits as `cancelled` (3).

## Help and `dh agents`

- **Help** for a plugin command comes from its spec, in the same layout as a
  built-in command's: the description, a leaf's declared options under
  "Options", and `-o` as the only global option. It never runs the tool. A
  leaf's usage line ends with its arguments, `<name>` when required and
  `[name]` when not, and its declared arguments are listed under
  "Arguments". A group without a subcommand prints its help.
- **A leaf's help ends with "Errors:",** listing the codes a tool can cause
  in the row format of `dh agents` (`<code>  <exit>  <description>`), with
  the descriptions `dh agents` uses:

  ```text
  Errors:
    tool_failed       6  The tool exited non-zero or was stopped by a signal; -o json adds its status or signal
    tool_unavailable  6  The tool doesn't exist or can't be run
  ```
- **`dh agents -o json`** lists plugin commands with the others. Each command
  a plugin adds has `"plugin": "<plugin name>"`. A leaf has its arguments,
  as in help, and its declared options. The manifest's `pluginFlags`
  lists the flags `dh` keeps on plugin commands:
  `["-o, --output <format>", "-h, --help"]`.
- **`dh agents`** without `-o json` adds, when there are plugin commands:
  `Plugin commands run a tool: their output is the tool's, -o json only makes dh's errors JSON, and other flags go to the tool.`
- **Error codes** `tool_failed` and `tool_unavailable` are in `dh agents`
  like every other code, and `status` and `signal` are among its optional
  error fields.

## Acceptance criteria

Each criterion is a behavior the implementation must prove, with an ID that
never changes and is never reused. Prove each one with automated tests where
practical; a criterion marked `manual` is proven by a run transcript in the PR
instead. Tests and PRs refer to criteria by ID, such as
`it("exec-2: -o out.csv goes to the tool", …)`.

### Loading specs

- **spec-1** With `DH_INSTALL_DIR` set to a test install holding the two specs
  in [Spec](#spec) in `dh-cli/shell/`, `dh node join`, `dh etcd`, `dh tls`,
  `dh ctl intraday truncate` and `dh ctl metadata list` are commands. Files
  not ending `.json`, and subdirectories, are ignored.
- **spec-7** Without `DH_INSTALL_DIR`, `dh` finds the install as
  [Loading](#loading) says:
  - from `bin/deephaven` on `PATH`, including through a symlink to it from
    another directory
  - from `~/deephaven/current`, when `deephaven` isn't on `PATH` or its
    install has no `dh-cli/shell/`
  - from `/usr/illumon/latest` when neither has `dh-cli/shell/`

  With `DH_INSTALL_DIR` set to a directory without `dh-cli/shell/`, there are
  no shell plugins, even when another location has some. No install at all
  adds no commands, prints nothing and isn't an error.
- **spec-2** Each of these makes the plugin `invalid`, with this reason, and
  adds none of its commands:
  - a file that isn't JSON: `not valid JSON`
  - a missing or absolute `tool`, or one that resolves outside the install:
    `tool: must be a path inside the install, such as bin/deephaven`
  - missing or empty top-level `commands`: `commands: can't be empty`
  - a missing name, or one that isn't a string: `<location>: needs a name`
  - a bad name:
    `<location>: "<name>" must be lowercase letters, digits and -, starting with a letter`
  - a command with both `commands` and `argv`, or neither:
    `<location>: needs either commands or argv`
  - a group with no subcommands: `<location>: commands can't be empty`
  - two siblings with one name: `<location>: two commands named <name>`
  - a missing `description`, or one that isn't a string:
    `<location>: needs a description`
  - an `argv` that isn't an array of strings:
    `<location>: argv must be an array of strings`
  - `options` that isn't an array, or an option without a string `flags`
    and `description`:
    `<location>: options must be an array of objects with flags and description`
  - an option declaring `-h` or `--help`:
    `<location>: options can't declare -h or --help`
  - `arguments` that isn't an array, or an argument without a string `name`
    and `description`, or with a `required` that isn't a boolean:
    `<location>: arguments must be an array of objects with name and description`
  - a bad argument name:
    `<location>: argument "<name>" must be lowercase letters, digits and -, starting with a letter`
  - `...` on any argument but the last:
    `<location>: only the last argument can end with ...`
  - a required argument after an optional one:
    `<location>: required argument <name> can't follow an optional one`
- **spec-3** A spec whose `apiVersion` isn't `1` is `unsupported`, with
  `Plugin API <n>; this dh supports 1.`, and adds no commands. A spec with
  fields `dh` doesn't know loads as if they weren't there.
- **spec-4** A plugin defining the top-level command `auth` is listed as
  `conflict` with `dh already has a built-in command named "auth".` Two
  plugins defining `node` are both listed as `conflict`, each with
  `<other plugin> also defines a command named "node".` A plugin in conflict
  adds none of its commands, including those that don't conflict.
- **spec-5** `dh plugin`, with and without `-o json`, matches
  [Managing plugins](PLUGINS.md#managing-plugins) for a valid, an `invalid`,
  an `unsupported` and a `conflict` plugin.
- **spec-6** A spec changed between two runs takes effect on the second.
  Loading writes nothing to the config directory.

### Running commands

- **exec-1** With a test tool that prints its arguments, `dh etcd status`
  runs it with `etcd status`, `dh node join` with `node join`, and
  `dh ctl intraday truncate -d --namespace=Foo -x` with
  `intraday truncate -d --namespace=Foo -x`. Arguments containing spaces,
  `'`, `"`, `$HOME`, `` `id` ``, `;`, `*`, a newline, non-ASCII text and an
  empty string reach the tool unchanged.
- **exec-2** After the command:
  - `-o json`, `-ojson`, `--output json` and `--output=json` are `dh`'s;
    `-o out.csv` goes to the tool
  - `--profile p`, `--no-prompt` and `-V` go to the tool
  - after `--`, `-h` and `-o json` go to the tool, and that `--` doesn't;
    `-- --` passes one `--`

  Before the command, `dh --profile p etcd status` and
  `dh --no-prompt etcd status` fail as `usage` with
  `--profile doesn't apply to dh etcd` and
  `--no-prompt doesn't apply to dh etcd`, without running the tool.
- **exec-3** `echo data | dh etcd …` gives the tool `data` on its standard
  input. Its standard output and error reach `dh`'s unchanged, with and
  without `-o json`.
- **exec-4** With `-o json`, a tool that prints two lines and exits 0 gives
  exactly those lines on standard output, and `dh` prints nothing. A tool that
  prints to both streams and exits 3 gives the same standard output, and on
  standard error what the tool wrote, then a `tool_failed` error object as the
  last line.
- **exec-5** A tool that exits 0 makes `dh` exit 0. Each of these fails with
  its code and message:
  - exit status 3: `tool_failed`, exit 6,
    `<tool file name> exited with status 3`; with `-o json`, `"status": 3`
    and no `signal`
  - stopped by `SIGKILL`: `tool_failed`, exit 6,
    `<tool file name> was stopped by SIGKILL`; with `-o json`,
    `"signal": "SIGKILL"` and no `status`
  - a `tool` that doesn't exist: `tool_unavailable`, exit 6,
    `<tool> doesn't exist`
  - a `tool` without execute permission: `tool_unavailable`, exit 6,
    `<tool> isn't executable`
- **exec-6** `SIGINT` sent to `dh`'s process group while the tool runs
  reaches the tool once. `dh` exits as `cancelled` (3) after the tool exits,
  and not before.
- **exec-7** `dh ctl intraday truncate --help` shows the description,
  `-d, --dry-run` and `-part, --partitions <arg>` under "Options", `-o` as the
  only global option, a usage line ending `[args...]`, and the "Errors:"
  section in [Help and `dh agents`](#help-and-dh-agents), without running the
  tool. `dh node --help` and `dh node` list `list` and `join`.
- **exec-8** `dh agents -o json` lists `dh ctl intraday truncate` with
  `"plugin": "ctl"`, the optional argument `args...` and its two options, and
  has `pluginFlags` as in [Help and `dh agents`](#help-and-dh-agents).
  `dh agents` lists `dh ctl intraday truncate [args...]` and the plugin
  commands line in [Help and `dh agents`](#help-and-dh-agents). Both lists
  include `tool_failed` and `tool_unavailable` with the descriptions in that
  section, and `status` and `signal` as optional error fields.
- **exec-9** `manual` On a Deephaven Enterprise node with the `deephaven`
  spec in its install, and without `DH_INSTALL_DIR` set, `dh node list` and
  `dh etcd status` print what `deephaven node list` and
  `deephaven etcd status` print, with the same exit status when they succeed,
  and a tool prompt works on a terminal.
- **exec-10** With a leaf declaring the arguments `service` with
  `"required": true`, and `files...`:
  - its help has the usage line `dh <path> [options] <service> [files...]`
    and lists both under "Arguments" with their descriptions
  - `dh agents -o json` lists them as `{ "name": "service", "optional": false }`
    and `{ "name": "files...", "optional": true }`, and `dh agents` lists
    `dh <path> <service> [files...]`
  - a leaf with `"arguments": []` shows no arguments in either
  - `dh <path>` with no arguments still runs the tool, which reports what's
    missing
