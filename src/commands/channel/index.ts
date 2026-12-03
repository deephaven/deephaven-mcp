import { styleText } from "node:util";
import { DEV_CHANNEL, RELEASE_CHANNEL } from "../../channel.ts";
import { defineCommand } from "../../cli/command.ts";
import { followedChannel, readMeta } from "../../install-meta.ts";
import { channelManifestUrl, fetchManifest, HttpError } from "../../updater.ts";
import { BIN, CHANNEL, VERSION } from "../../version.ts";
import { use } from "./use.ts";

/**
 * Listed on every install. Any other channel is listed only on an install that
 * follows it, so people and agents learn an alpha channel's name only from
 * whoever shares it.
 */
const LISTED = [RELEASE_CHANNEL, "rc"];
const UNKNOWN = "?";

/**
 * A channel's current version, and what to show for it: the version, `not
 * published` on a 404, or `?` on any other failure (with `version` null).
 */
async function currentVersion(
  channel: string,
  signal: AbortSignal,
): Promise<{ version: string | null; shown: string }> {
  try {
    const { version } = await fetchManifest(
      channelManifestUrl(channel),
      signal,
    );
    return { version, shown: version };
  } catch (e) {
    signal.throwIfAborted();
    const notFound = e instanceof HttpError && e.status === 404;
    return { version: null, shown: notFound ? "not published" : UNKNOWN };
  }
}

/** `channel` alone lists release, rc and the followed channel, like `auth` lists profiles. */
export const channel = defineCommand({
  name: "channel",
  description: "List release channels, marking the one this install follows.",
  commands: [use],

  async run(ctx) {
    const build = { build: CHANNEL, version: VERSION };
    // Dev builds follow no channel, and from source process.execPath is the bun
    // runtime, so they report `dev` without reading dh.meta or the network.
    if (CHANNEL === DEV_CHANNEL) {
      return {
        human: `${DEV_CHANNEL} (never updates)`,
        json: { channels: [], ...build },
      };
    }
    const followed = followedChannel(await readMeta());
    const names = LISTED.includes(followed) ? LISTED : [...LISTED, followed];
    const rows = await Promise.all(
      names.map(async (name) => ({
        channel: name,
        following: name === followed,
        ...(await currentVersion(name, ctx.signal)),
      })),
    );
    const width = Math.max(...names.map((name) => name.length));
    const human = rows.map(
      (row) =>
        `${row.following ? styleText("green", "●") : " "} ${row.channel.padEnd(width)}   ${row.shown}`,
    );
    const unknown = rows.filter((row) => row.shown === UNKNOWN);
    if (unknown.length) {
      human.push(
        `! Couldn't check ${unknown.map((row) => row.channel).join(", ")}.`,
      );
    }
    if (CHANNEL !== followed) {
      const off =
        process.env.DH_AUTO_UPDATE === "off" ? "; auto-update is off" : "";
      human.push(
        `! Running ${VERSION} from the ${CHANNEL} channel, not ${followed}${off}.`,
        `  Run \`${BIN} channel use ${followed}\` to install ${followed}'s build now.`,
      );
    }
    const channels = rows.map(({ channel, version, following }) => ({
      channel,
      version,
      following,
    }));
    return { human, json: { channels, ...build } };
  },
});
