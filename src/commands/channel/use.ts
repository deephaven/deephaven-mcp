import { switchChannel } from "../../actions/channel/switch.ts";
import { channelError, DEV_CHANNEL } from "../../channel.ts";
import { defineCommand } from "../../cli/command.ts";
import { DhError } from "../../errors.ts";
import { skipAutoUpdate } from "../../updater.ts";
import { BIN, CHANNEL } from "../../version.ts";

export const use = defineCommand({
  name: "use",
  description: "Follow a release channel and update to its build now.",
  args: [
    { name: "<channel>", description: "Channel name, e.g. release or rc." },
  ],

  async run(ctx, [name]) {
    // This command is its own update check, so it never auto-updates after
    // itself: not after a failure, nor over the build it just installed.
    skipAutoUpdate();
    const channel = name ?? "";
    const invalid = channelError(channel);
    if (invalid) {
      throw new DhError(
        "usage",
        invalid,
        `Run \`${BIN} channel use release\` to follow the default channel.`,
      );
    }
    // Dev builds (from source or a local build) are never replaced, like auto-update.
    if (CHANNEL === DEV_CHANNEL) {
      throw new DhError(
        "usage",
        `${BIN} channel use needs an installed ${BIN}`,
        "Install it with the install script, then run this again.",
      );
    }

    const { from, to } = await switchChannel(channel, ctx.lifecycle);
    return {
      human: [
        `✔ Following ${channel}`,
        to === from ? `  Already on ${to}` : `  Updated ${from} → ${to}`,
      ],
      json: { channel, from, to },
    };
  },
});
