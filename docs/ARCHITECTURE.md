# dh — Architecture

How the `dh` source is organized, and the conventions for adding commands.
Setup, tests and releases are in the [Developer Guide](DEVELOPER_GUIDE.md).
How builds are versioned, published and auto-updated is in
[Release architecture](RELEASE_ARCHITECTURE.md).

## Commands are questions and actions

A command's `run` function is a short script. Each step is either a question or
an action:

|              | Does                                                    | Takes                                     | Returns                           | Doesn't                                     |
| ------------ | ------------------------------------------------------- | ----------------------------------------- | --------------------------------- | ------------------------------------------- |
| **Question** | Gets an answer from a flag, env var, stdin, or a prompt | `ctx.ui`, the command's flags, plain data | plain data                        | call a server or write the config directory |
| **Action**   | Calls servers and reads or writes the config directory  | plain data                                | plain data, or throws a `DhError` | prompt                                      |

`run` returns an `Output`. The shared handler prints it and turns errors into
exit codes, so commands don't do either.

`dh auth login` ([login.ts](../src/commands/auth/login.ts)) runs:

```text
askLoginTarget → trustAndResolveServer → connectServer → offeredMethods
  → askSignInMethod → askSignInCredentials → signIn → confirmSsoAccount
  → askMakeDefault → commitSignIn → Output
```

Reading `run` tells you what a command does, and a change in behavior shows up
as a changed line there. The details are one call down.

Because actions take plain data, it doesn't matter where the answers came from.
`dh auth migrate` reads them from an old config file and calls the same `signIn`
and `commitSignIn` as login. Saved profiles and `DH_CLI_*` environment variables
also go through `signIn`, so a new sign-in method needs one case in
`askSignInCredentials` and one in `signInAction`. Code outside the CLI, like an MCP
tool, could call the actions the same way. Actions can be tested without a
terminal, and questions with a fake `Prompter`.

Every prompt names the flag that answers it. With `--no-prompt` or no terminal,
the question fails with that flag in the error message.

Login asks every question before uploading a key. If the user presses Ctrl-C at
"Make this the default?", nothing has been written. Other commands should do the
same: ask everything before the first step that can't be undone.

The shared handler provides help, `-o json`, `--profile`, `--no-prompt`, error
codes, and the `dh agents` listing. A new command gets all of them, and a new
global flag reaches every command.

## Layout

```mermaid
flowchart LR
  main["main.ts<br/>root settings, exit codes"] --> handler["cli/command.ts<br/>shared handler"]
  handler --> run["command's run()"]
  run --> q["questions<br/>commands/&lt;group&gt;/questions.ts"]
  run --> a["actions<br/>actions/&lt;area&gt;/"]
  q --> ui["ui/prompt.ts"]
  a --> net["servers"]
  a --> disk["config directory"]
```

| Path                                                                 | Holds                                                                                 | Imports                                        |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ---------------------------------------------- |
| [src/main.ts](../src/main.ts)                                        | Root command settings; turns any thrown error into an exit code                       | everything below                               |
| [src/cli/](../src/cli/)                                              | `defineCommand`, `Context`, `Output`, the global flags; `readSecret` for secret flags | `ui`, `output`, `errors`, `actions/auth/store` |
| [src/output.ts](../src/output.ts), [src/errors.ts](../src/errors.ts) | The only writer to stdout/stderr; `DhError` and the error codes                       | `output` imports `errors`                      |
| [src/ui/](../src/ui/)                                                | The `Prompter` interface and its Ink implementation                                   | `errors`                                       |
| [src/commands/](../src/commands/)                                    | One file per command, plus each group's `questions.ts`                                | `cli`, actions                                 |
| [src/actions/](../src/actions/)                                      | Actions, one folder per area; [auth/](../src/actions/auth/): sign-in, profiles, keys, the config store; [console/](../src/actions/console/): console discovery, settings and lifecycle; [channel/](../src/actions/channel/): channels' current versions and switching channels; [object/](../src/actions/object/): a console's objects and following object ids | `errors`, `output`, `net`          |
| [src/plugins/](../src/plugins/)                                      | Plugins: the sandbox (QuickJS runtimes, proxies, and the adapters that expose the JS API), the view registry and runner, and the built-in plugins in `builtin/`; see [TypeScript plugins design](PLUGINS_TS_DESIGN.md#sandbox) | `errors`, `debug`, `output`, `cli/lifecycle`   |
| [packages/cli-plugin/](../packages/cli-plugin/)                      | `@deephaven/cli-plugin`: `definePlugin`, the plugin types, spec checks and the build that bundles a plugin | —                                              |
| [src/net.ts](../src/net.ts)                                          | Which URLs are local, and which may supply code                                       | —                                              |
| [src/channel.ts](../src/channel.ts), [src/updater.ts](../src/updater.ts), [src/install-meta.ts](../src/install-meta.ts) | Release channels, self-update and `dh.meta`; see [Release architecture](RELEASE_ARCHITECTURE.md#where-it-lives) | `version`, `net`                               |

Imports go down the table. `cli/`, `output.ts`, `errors.ts` and `ui/` are shared
by every command and contain nothing auth-specific, except that `Context.store`
is the profile store from `actions/auth/store.ts`; every command signs in with a
profile. Actions for a new area, such as running queries, go in a folder beside
`actions/auth/`, mirroring its commands in `commands/<group>/`.

Console actions sequence authentication, discovery, and lifecycle work.
Within `actions/console/`, `store.ts` owns registry reconciliation and selections,
`settings.ts` owns validation and override merging, `enterprise.ts` adapts server
APIs, and `reporting.ts` builds lifecycle report data.

## Adding a command

Create `src/commands/<group>/<name>.ts`:

```ts
export const status = defineCommand({
  name: "status",
  description: "Check the profile against its server.",
  async run(ctx) {
    const session = await requireAuth(ctx.profileFlag, ctx.store);
    disconnectServer(session);
    return {
      human: `✔ Logged in to ${session.origin} as ${session.user}`,
      json: { server: session.origin, user: session.user },
    };
  },
});
```

Then add it to its parent's `commands` list
([auth/index.ts](../src/commands/auth/index.ts) or
[root.ts](../src/commands/root.ts)).

Arguments and options go on the spec as `args` and `options` (commander
`Option`s). `run` receives `(ctx, args, opts)`, with `opts` typed by
`defineCommand<MyOptions>`. A command that talks to a server starts with
`requireAuth(ctx.profileFlag, ctx.store)`.

## Writing questions and actions

A question returns the flag's value if one was given, then the only sensible
answer if there is one, and otherwise asks. It passes the answering flag to the
prompt: `ui.select(message, choices, "--method")`. Reading files and env vars
the user pointed to is fine.

An action can print progress with `note(...)`. Anything the command might show
differently, like warnings, is returned instead.

Errors are `DhError(code, message, hint?, reason?)`, caught only in
[main.ts](../src/main.ts). New codes go in [errors.ts](../src/errors.ts) and
show up in `dh agents`.

`Context.lifecycle` owns cancellation and cleanup for one invocation.
Pass it to actions that need it, or just its signal to request helpers; never
use a global lifecycle. [cli/run.ts](../src/cli/run.ts) handles signals and cleanup.
Acquisition actions register connection cleanup before returning, and close
connections immediately if cancellation or cleanup prevents registration.
On Unix, CA re-runs use a separate process group; the parent forwards signals
so terminal and directly delivered interrupts reach the child only once.

`Output.human` is for people and `Output.json` for `-o json`. In JSON mode,
stdout carries only the result and everything else goes to stderr.

Human lines and notes stay plain text. On a terminal,
[output.ts](../src/output.ts) colors a leading `✔`, `✖` or `!`, dims `…`
progress lines, and colors `` `commands` `` in backticks and a URL alone on its
line.

Keep lines short, since names and URLs make them long fast. Put a reason, a hint
or a detail on its own indented line under the main line. A `DhError`'s `hint`
and `detail` print that way already.

### Failure reporting

Write coherent prose for the operation, not a field dump. These rules select
information, not wording or line order. Avoid repetition and sensitive payloads.
Never include CLI-generated authentication secrets in diagnostic reports.
The SSO sign-in link is an intentional exception for completing sign-in; it
contains a one-time secret and should be handled as sensitive.
Third-party error details and user-supplied values are not guaranteed secret-free.

| Information | Include when | Example |
| --- | --- | --- |
| Summary | Cancellation or failure occurs | `✖ Cancelled.` |
| Operation and target | Waiting outside the CLI | `Cancelled while waiting for console abc123 to start.` |
| Elapsed time | Interrupted during a long-running wait (5s or more) | `Waited 95s.` |
| Last observed state | Available and useful for understanding the result | `Last observed: Initializing, 5s ago.` |
| Confirmed progress | Some steps completed before interruption or failure | `Request accepted; startup not yet confirmed.` |
| Outcome | The operation's result needs clarification | `Result unknown.` |
| Remote continuation | Remote work continues, stopped, or cannot be confirmed | `Work continues on the server.` |
| Resource or operation identifier | Needed to inspect or recover across invocations | `Console abc123 has not finished starting.` |
| Underlying reason | A concrete failure reason is available | `Connection refused.` |
| Follow-up command | A command can establish the result or help recover | `Check status: <command>` |
| Retry warning | Retrying could duplicate work or side effects | `Check the existing operation before retrying.` |
| Other guidance | Action is needed but no suitable command exists | `Check your server permissions.` |
| Cleanup diagnostic | Cleanup failed, regardless of the primary result | `Cleanup failed: <reason>.` |

Prompt cancellation needs only `✖ Cancelled.`, plus any cleanup failure.
Don't imply remote work stopped or failed without evidence.

Actions use `runLifecycleAction(lifecycle, report, work, ...args)` to scope
reporting to their work. Successful actions restore their caller's context;
failures retain it, and interruption captures it before cleanup. Commands only sequence questions
and actions, without setting or clearing reporting state.
Keep wrappers short: pass a named implementation helper and its arguments to
`runLifecycleAction`; pass the report to that helper only when it needs updating.

Reports are plain data: `human` contains operation wording, alongside structured
facts for JSON. Actions build and update reports where those facts are known;
there are no presentation callbacks or phase-to-message dispatchers.
[output.ts](../src/output.ts) appends reasons, guidance, quoted recovery commands
and cleanup failures; don't repeat these in operation prose.

## Keeping functions readable

Use published JS API types and non-deprecated properties. Preserve their
nullability; do not invent optional fields or compatibility fallbacks.
Keep partial API mocks checked against the members their tests exercise.

A function's doc comment says what it does, and its body should show how without
reading the functions it calls. When a function gets long, split it into named
steps; when a step can't be split usefully, give it a one-line comment saying
why it's there.

A ternary can't contain another ternary, even inside an object or template in
one of its branches. Use early returns, a `switch`, or a small named function.
Biome's `noNestedTernary` catches the direct cases; reviewers catch the rest.

## Naming

Names should make sense where they're called, not just where they're defined.

- Questions start with `ask` or `confirm` and name the answer:
  `askSignInMethod`, `askMakeDefault`, `confirmSsoAccount` (rather than
  `askMethod`).
- Actions are a verb and an object: `connectServer`, `commitSignIn`,
  `removeProfiles`, `trustAndResolveServer` (rather than `connect` or `open`).
  Internal implementations add `Action`: `removeProfiles` wraps `removeProfilesAction`.
- Data types name what they hold: `SignInRequest`, `ProfileToSave`,
  `OfferedMethod`, `PriorSignIn` (rather than `how`, `known` or `recipe`).
- Shared modules don't use auth terms.
- Environment variables `dh` defines start with `DH_CLI_`, such as
  `DH_CLI_PROFILE` — Deephaven Enterprise's own scripts set other `DH_`
  variables, such as `DH_INSTALL_DIR` and `DH_CONFIG_DIR`. A Deephaven
  variable `dh` reads for the same thing keeps its name, such as
  `DH_INSTALL_DIR` for the install shell plugins come from.

## Review checklist

- `run` is a list of questions and actions, with no prompts or server calls
  written inline.
- Actions don't take a `Prompter`, and questions don't call servers.
- New prompts name their flag, and the flag works without a terminal.
- `bun run check` and `bun test` pass.
- [AUTH.md](AUTH.md) covers any change in how `dh auth` behaves.
