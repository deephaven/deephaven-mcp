import { channelError, DEV_CHANNEL } from "../../channel.ts";
import { defineCommand } from "../../cli/command.ts";
import { DhError, reasonOf } from "../../errors.ts";
import { stageMeta, withMetaLock } from "../../install-meta.ts";
import {
  channelManifestUrl,
  download,
  executableChanged,
  fetchManifest,
  HttpError,
  type Manifest,
  PLATFORM,
  skipAutoUpdate,
  stageExecutable,
} from "../../updater.ts";
import { BIN, CHANNEL, VERSION } from "../../version.ts";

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

    // Check the channel and download its build before saving anything, so a
    // typo or a failed download leaves the install as it was. Always the
    // channel's own manifest: DH_UPDATE_URL redirects only auto-update.
    const url = channelManifestUrl(channel);
    let manifest: Manifest;
    try {
      manifest = await fetchManifest(url, ctx.signal);
    } catch (e) {
      ctx.signal.throwIfAborted();
      if (e instanceof HttpError && e.status === 404) {
        throw new DhError(
          "channel_not_found",
          `No published build on channel ${channel}`,
          `Run \`${BIN} channel use release\` to follow the default channel.`,
        );
      }
      throw new DhError(
        "server_unreachable",
        `Could not check channel ${channel}`,
        undefined,
        reasonOf(e),
      );
    }

    if (manifest.version !== VERSION && !manifest.binaries[PLATFORM]) {
      throw new DhError(
        "server_unreachable",
        `Channel ${channel} has no ${PLATFORM} build of ${manifest.version}; nothing changed`,
      );
    }
    let binary: Uint8Array | undefined;
    try {
      binary = await download(manifest, url, ctx.signal);
    } catch (e) {
      ctx.signal.throwIfAborted();
      throw new DhError(
        "server_unreachable",
        `Could not download ${manifest.version} from channel ${channel}; nothing changed`,
        `Run \`${BIN} channel use ${channel}\` again.`,
        reasonOf(e),
      );
    }
    // Both files are written first, so a failure there (a full disk) changes
    // nothing; then, under the dh.meta lock, two renames swap the build and save
    // the channel together.
    const build = binary && (await stageExecutable(binary));
    try {
      await withMetaLock(
        async () => {
          // VERSION, which decided whether to download, must still describe the
          // installed build.
          if (executableChanged()) {
            throw new DhError(
              "internal",
              `Another ${BIN} replaced the executable during the switch; nothing changed`,
              `Run \`${BIN} channel use ${channel}\` again.`,
            );
          }
          const meta = await stageMeta({ channel });
          try {
            await build?.commit();
          } catch (e) {
            await meta.discard();
            throw e;
          }
          await meta.commit();
        },
        { wait: true },
      );
    } finally {
      // Gone once committed.
      await build?.discard();
    }
    const to = manifest.version;
    return {
      human: [
        `✔ Following ${channel}`,
        to === VERSION ? `  Already on ${to}` : `  Updated ${VERSION} → ${to}`,
      ],
      json: { channel, from: VERSION, to },
    };
  },
});
