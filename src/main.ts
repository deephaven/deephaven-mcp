import { writeSync } from "node:fs";
import { homedir } from "node:os";
import { sep } from "node:path";
import { styleText } from "node:util";
import { Command, CommanderError, Help } from "commander";
import { configDir } from "./actions/auth/store.ts";
import { RELEASE_CHANNEL } from "./channel.ts";
import { commandPath, GLOBAL_OPTIONS, registerCommand } from "./cli/command.ts";
import { CommandLifecycle } from "./cli/lifecycle.ts";
import { runWithLifecycle } from "./cli/run.ts";
import { rootCommand } from "./commands/root.ts";
import { debugEnabled } from "./debug.ts";
import { commandUsageError } from "./errors.ts";
import { err, reportError, setFormat } from "./output.ts";
import { autoUpdate } from "./updater.ts";
import { BIN, CHANNEL, VERSION } from "./version.ts";

const blue = (s: string) => styleText("blue", s);

/** Known before parsing, so even argument errors honor `-o json`. Last one wins, as in commander. */
function formatFromArgs(args: string[]): "human" | "json" | "silent" {
  let format: "human" | "json" | "silent" = "human";
  for (let i = 0; i < args.length; i++) {
    const a = args[i] ?? "";
    if (a === "--") break;
    const value = outputFlagValue(a, args[i + 1]);
    if (value === "json" || value === "human" || value === "silent")
      format = value;
  }
  return format;
}

/** The value `arg` gives `-o`, in any spelling: `-o json`, `-ojson`, `--output json`, `--output=json`. */
function outputFlagValue(
  arg: string,
  next: string | undefined,
): string | undefined {
  if (arg === "-o" || arg === "--output") return next;
  if (arg.startsWith("--output=")) return arg.slice("--output=".length);
  if (arg.startsWith("-o") && arg.length > 2) return arg.slice(2);
  return undefined;
}

/** The deepest command `args` name, e.g. `auth status` in `dh auth status extra`. */
function commandIn(args: string[]): Command {
  let cmd = root;
  for (let i = 0; i < args.length; i++) {
    const a = args[i] ?? "";
    if (a === "--") break;
    // The global flags that take a value; the value isn't a command.
    if (a === "--profile" || a === "-o" || a === "--output") i++;
    if (a.startsWith("-")) continue;
    const sub = cmd.commands.find((c) => c.name() === a);
    if (!sub) break;
    cmd = sub;
  }
  return cmd;
}

/** `rc (config ~/.deephaven/cli-rc)`; just the channel if there's no home directory. */
function channelLine(): string {
  let dir: string;
  try {
    dir = configDir();
  } catch {
    return styleText("yellow", CHANNEL);
  }
  const home = homedir();
  if (home && (dir === home || dir.startsWith(home + sep))) {
    dir = `~${dir.slice(home.length)}`;
  }
  return `${styleText("yellow", CHANNEL)} (config ${dir})`;
}

const root = new Command()
  .name(BIN)
  .version(`${BIN} ${VERSION}`, "-V, --version", "Show the version number.")
  .helpOption("-h, --help", "Show this help.")
  .configureHelp({
    showGlobalOptions: true,
    /** Show root options only; group options belong to the group's action. */
    visibleGlobalOptions(cmd) {
      let root = cmd;
      while (root.parent) root = root.parent;
      if (root === cmd) return [];
      return root.options.filter((option) => !option.hidden);
    },
    styleTitle: (s) => styleText("bold", s),
    styleCommandText: (s) => styleText(["bold", "magenta"], s),
    styleOptionTerm: blue,
    styleSubcommandTerm: blue,
    styleArgumentTerm: blue,
    // Show the version under "Usage:"; it matters because the CLI updates itself.
    // On non-release builds, add the channel and its config folder.
    formatHelp(cmd, helper) {
      const [usage = "", ...rest] = Help.prototype.formatHelp
        .call(helper, cmd, helper)
        .split("\n");
      const version = `${helper.styleTitle("Version:")} ${styleText("yellow", VERSION)}`;
      const channel =
        CHANNEL === RELEASE_CHANNEL
          ? []
          : [`${helper.styleTitle("Channel:")} ${channelLine()}`];
      return [usage, version, ...channel, ...rest].join("\n");
    },
  })
  // Synchronous, so nothing is lost when the process exits right after.
  .configureOutput({
    writeOut: (s) => writeSync(1, s),
    writeErr: (s) => writeSync(2, s),
    // Errors are printed by reportError, as text or JSON.
    outputError: () => {},
  })
  .exitOverride();
for (const option of GLOBAL_OPTIONS) root.addOption(option);
// After the settings above, so subcommands inherit them.
const lifecycle = new CommandLifecycle();
registerCommand(root, rootCommand, lifecycle);

setFormat(formatFromArgs(process.argv.slice(2)));
let code = 0;
try {
  await runWithLifecycle(lifecycle, async () => {
    try {
      await root.parseAsync();
    } catch (error) {
      if (error instanceof CommanderError && error.exitCode !== 0) {
        throw commandUsageError(
          error.message,
          commandPath(commandIn(process.argv.slice(2))),
        );
      }
      throw error;
    }
  });
} catch (e) {
  // --help and --version: answered, with no update check.
  if (e instanceof CommanderError && e.exitCode === 0) process.exit(0);
  code = reportError(e, {
    ...lifecycle.failureReport,
    command:
      lifecycle.failureReport.command ??
      commandPath(commandIn(process.argv.slice(2)), false),
  });
}

// `dh channel use` is its own update check, so no auto-update runs after it:
// not after a failure, even of its arguments, nor over the build it installed.
const updatesItself =
  commandPath(commandIn(process.argv.slice(2)), false) === "channel use";
if (code !== 3 && !updatesItself) {
  try {
    await autoUpdate();
  } catch (e) {
    if (debugEnabled()) err(`${BIN}: auto-update failed: ${e}`);
  }
}
// The Deephaven client libraries keep sockets open.
process.exit(code);
