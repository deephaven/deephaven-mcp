import { type Command, Option } from "commander";
import { Store } from "../actions/auth/store.ts";
import { commandUsageError, type DhError } from "../errors.ts";
import { result, setFormat } from "../output.ts";
import { lazyPrompter, type Prompter } from "../ui/prompt.ts";
import type { CommandLifecycle } from "./lifecycle.ts";

/** What every command gets, built once from the global flags. */
export interface Context {
  /** Cancellation and cleanup for this command invocation. */
  lifecycle: CommandLifecycle;
  /** The command's cancellation signal. */
  signal: AbortSignal;
  /** The config directory: profiles and credentials. */
  store: Store;
  /** Questions for the user; without a terminal or with --no-prompt, they fail naming the flag. */
  ui: Prompter;
  /** True with `-o json`. */
  json: boolean;
  /** `--profile`, then `DH_CLI_PROFILE`. */
  profile?: string;
  /** `--profile` alone, without the `DH_CLI_PROFILE` fallback. */
  profileFlag?: string;
  /** True with --no-prompt (or the hidden --no-input). */
  noPrompt: boolean;
  /** The whole command tree, for help and `dh agents`. */
  cli: Command;
}

/** A command's result: what to print for people, and the `-o json` value. */
export interface Output {
  /** Human output or a function that builds it when needed. */
  human: string | string[] | (() => string | string[]);
  /** Skip generic human styling when the output manages its own presentation. */
  humanRaw?: boolean;
  /** A JSON value or a function that builds it when needed. */
  json: unknown;
  /** The command succeeded without a result to print. */
  empty?: boolean;
  /** A partial failure: reported after the result, and sets the exit status. */
  error?: DhError;
}

/** One positional argument. */
export interface ArgSpec {
  /** Commander syntax: `<required>` or `[optional]`. */
  name: string;
  description?: string;
}

/**
 * One command. `run` reads as its script, alternating questions (prompts via
 * `ctx.ui`, returning plain answers) and actions (network and disk, never
 * prompting), and returns what to print.
 */
export interface CommandSpec<Opts = Record<string, never>> {
  name: string;
  /** One line, shown in help and `dh agents`. */
  description: string;
  args?: ArgSpec[];
  /** The command's own flags; global ones come from {@link GLOBAL_OPTIONS}. */
  options?: Option[];
  /** `args` in declared order; `opts` are the parsed `options`. */
  run(ctx: Context, args: (string | undefined)[], opts: Opts): Promise<Output>;
  /** Subcommands; they inherit the global flags. */
  commands?: CommandSpec<never>[];
}

/** Only checks the shape; `opts` is typed as `Opts`. */
export function defineCommand<Opts = Record<string, never>>(
  spec: CommandSpec<Opts>,
): CommandSpec<Opts> {
  return spec;
}

/** The flags every command accepts. */
export const GLOBAL_OPTIONS = [
  new Option("--profile <name>", "Profile to use (env DH_CLI_PROFILE)."),
  new Option("-o, --output <format>", "Output format.")
    .choices(["human", "json", "silent"])
    .default("human"),
  new Option(
    "--no-prompt",
    "Never prompt; fail with the flag to pass instead.",
  ),
  // The older name; agents trained on other CLIs may still reach for it.
  new Option("--no-input").hideHelp(),
];

/** {@link GLOBAL_OPTIONS} as commander parses them. `prompt`/`input` are false with `--no-prompt`/`--no-input`. */
interface GlobalOptions {
  profile?: string;
  output?: "human" | "json" | "silent";
  prompt?: boolean;
  input?: boolean;
}

/** Builds the {@link Context} from `cmd`'s parsed global flags, and sets the output format. */
function contextFromFlags(cmd: Command, lifecycle: CommandLifecycle): Context {
  const g = cmd.optsWithGlobals() as GlobalOptions;
  const noPrompt = g.prompt === false || g.input === false;
  setFormat(g.output ?? "human");
  let cli = cmd;
  while (cli.parent) cli = cli.parent;
  lifecycle.setFailureReport({
    command: commandPath(cmd, false),
  });
  return {
    lifecycle,
    signal: lifecycle.signal,
    store: new Store(),
    ui: lazyPrompter(!noPrompt),
    json: g.output === "json",
    profile: g.profile ?? (process.env.DH_CLI_PROFILE || undefined),
    profileFlag: g.profile,
    noPrompt,
    cli,
  };
}

/** Commander may consume a child's option on an ancestor with the same flag. */
function commandOptions(cmd: Command): Record<string, unknown> {
  const options = { ...cmd.opts() };
  const inherited = cmd.optsWithGlobals();
  for (const option of cmd.options) {
    const key = option.attributeName();
    if (options[key] === undefined && inherited[key] !== undefined) {
      options[key] = inherited[key];
    }
  }
  return options;
}

/** Wires `spec` onto `cmd`: arguments, options, the shared handler, then subcommands. */
export function registerCommand(
  cmd: Command,
  spec: CommandSpec<never>,
  lifecycle: CommandLifecycle,
): Command {
  cmd.description(spec.description);
  for (const a of spec.args ?? []) cmd.argument(a.name, a.description);
  for (const o of spec.options ?? []) cmd.addOption(o);
  // Checked below, so a typo'd subcommand and an extra argument read the same.
  cmd.allowExcessArguments();
  cmd.action(async (...params: unknown[]) => {
    const self = params.at(-1) as Command;
    const extra = self.args[spec.args?.length ?? 0];
    if (extra !== undefined) {
      throw commandUsageError(
        `Unknown command or extra argument "${extra}"`,
        commandPath(self),
      );
    }
    const out = await spec.run(
      contextFromFlags(self, lifecycle),
      self.processedArgs as (string | undefined)[],
      commandOptions(self) as never,
    );
    result(
      () => (typeof out.human === "function" ? out.human() : out.human),
      out.json,
      out.empty,
      out.humanRaw,
    );
    if (out.error) throw out.error;
  });
  // `command()` (not addCommand) so subcommands inherit the root's settings.
  for (const child of spec.commands ?? []) {
    registerCommand(cmd.command(child.name), child, lifecycle);
  }
  return cmd;
}

/** `cmd` as typed, e.g. `dh auth status`. */
export function commandPath(cmd: Command, includeRoot = true): string {
  const names: string[] = [];
  for (let c: Command | null = cmd; c; c = c.parent) names.unshift(c.name());
  return names.slice(includeRoot ? 0 : 1).join(" ");
}
