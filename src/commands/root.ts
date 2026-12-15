import { styleText } from "node:util";
import type { Profile } from "../actions/auth/store.ts";
import { defineCommand } from "../cli/command.ts";
import { BIN, CHANNEL, VERSION } from "../version.ts";
import { agents } from "./agents.ts";
import { auth } from "./auth/index.ts";
import { channel } from "./channel/index.ts";
import { exec } from "./console/exec.ts";
import { consoleCommand } from "./console/index.ts";
import { objectCommand } from "./object/index.ts";

/** `dh` alone: help and who's logged in. Every command is listed under `commands`. */
export const rootCommand = defineCommand({
  name: BIN,
  description: "Deephaven command line interface.",
  commands: [auth, consoleCommand, exec, objectCommand(), channel, agents],

  async run(ctx) {
    let p: Profile | undefined;
    let readable = true;
    try {
      const { config } = await ctx.store.read();
      p = config.defaultProfile
        ? config.profiles[config.defaultProfile]
        : undefined;
    } catch {
      readable = false;
    }
    return {
      human: [
        ctx.cli.helpInformation().trimEnd(),
        "",
        loginLine(readable, p),
        styleText(
          "dim",
          `For agents: \`${BIN} agents\` summarizes commands and error codes (\`-o json\` for everything).`,
        ),
      ],
      json: {
        version: VERSION,
        channel: CHANNEL,
        default: p ? { profile: p.name, server: p.server, user: p.user } : null,
      },
    };
  },
});

/** Who's logged in by default, or what to run next. `readable`: whether the config could be read. Colored only on a terminal. */
function loginLine(readable: boolean, p: Profile | undefined): string {
  if (!readable) return `! Run \`${BIN} auth\` to check your profiles.`;
  if (!p) {
    return `${styleText(["yellow", "bold"], "Not logged in.")} Run \`${BIN} auth login\` to get started.`;
  }
  return `${styleText("green", "●")} Logged in as ${styleText("bold", p.name)}`;
}
