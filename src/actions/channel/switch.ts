/**
 * Switching an install to another release channel: the work behind
 * `dh channel use`.
 */
import type { CommandLifecycle } from "../../cli/lifecycle.ts";
import { DhError, reasonOf } from "../../errors.ts";
import {
  commitInstall,
  readMeta,
  type Staged,
  withMetaLock,
} from "../../install-meta.ts";
import {
  channelManifestUrl,
  download,
  fetchManifest,
  HttpError,
  type Manifest,
  PLATFORM,
  stageExecutable,
} from "../../updater.ts";
import { BIN, VERSION } from "../../version.ts";

/** The versions before and after a switch; equal when already current. */
export interface Switched {
  from: string;
  to: string;
}

/**
 * Follows `channel` and installs its build: checks the channel, downloads and
 * verifies the build if its version differs from the installed one in
 * dh.meta, then saves the channel and version and swaps the build together
 * under the dh.meta lock. A failure or a cancellation at any step leaves the
 * install as it was.
 */
export async function switchChannel(
  channel: string,
  lifecycle: CommandLifecycle,
): Promise<Switched> {
  const installed = (await readMeta()).version;
  // Always the channel's own manifest: DH_CLI_UPDATE_URL redirects only auto-update.
  const url = channelManifestUrl(channel);
  const manifest = await fetchChannelManifest(channel, url, lifecycle.signal);
  const binary = await downloadBuild(
    channel,
    manifest,
    url,
    installed,
    lifecycle.signal,
  );
  await install(channel, manifest.version, installed, binary, lifecycle);
  return { from: installed ?? VERSION, to: manifest.version };
}

/**
 * Fetches `channel`'s manifest from `url`. Throws `channel_not_found` if the
 * channel has no published build, `server_unreachable` on any other failure.
 */
async function fetchChannelManifest(
  channel: string,
  url: URL,
  signal: AbortSignal,
): Promise<Manifest> {
  try {
    return await fetchManifest(url, signal);
  } catch (e) {
    signal.throwIfAborted();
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
}

/** The channel's build for this platform, or undefined when its version is `installed`. */
async function downloadBuild(
  channel: string,
  manifest: Manifest,
  url: URL,
  installed: string | undefined,
  signal: AbortSignal,
): Promise<Uint8Array | undefined> {
  if (manifest.version !== installed && !manifest.binaries[PLATFORM]) {
    throw new DhError(
      "server_unreachable",
      `Channel ${channel} has no ${PLATFORM} build of ${manifest.version}; nothing changed`,
    );
  }
  try {
    return await download(manifest, url, installed, signal);
  } catch (e) {
    signal.throwIfAborted();
    throw new DhError(
      "server_unreachable",
      `Could not download ${manifest.version} from channel ${channel}; nothing changed`,
      `Run \`${BIN} channel use ${channel}\` again.`,
      reasonOf(e),
    );
  }
}

/**
 * Saves `channel` and `version` and swaps in `binary` (if any) together. Both
 * files are written to temp files first, so a failed write changes nothing;
 * then, under the dh.meta lock, two renames commit them.
 */
async function install(
  channel: string,
  version: string,
  installed: string | undefined,
  binary: Uint8Array | undefined,
  lifecycle: CommandLifecycle,
): Promise<void> {
  // A cancelled command exits once its cleanup finishes, without finishing
  // this function. So the cleanup waits for the staging write and any commit
  // already under way (writing dh.meta's temp file, the renames, or a Windows
  // rollback), then deletes the staged build if it is still there.
  let staging: Promise<Staged | undefined> | undefined;
  let committing: Promise<void> | undefined;
  lifecycle.onCleanup(async () => {
    const staged = await staging?.catch(() => undefined);
    await committing?.catch(() => {});
    await staged?.discard();
  });
  staging = binary && stageExecutable(binary);
  const build = await staging;
  try {
    await withMetaLock(
      async () => {
        // The installed version, which decided whether to download, must not
        // have changed meanwhile.
        if ((await readMeta()).version !== installed) {
          throw new DhError(
            "internal",
            `Another ${BIN} installed a build during the switch; nothing changed`,
            `Run \`${BIN} channel use ${channel}\` again.`,
          );
        }
        // Cancelled while waiting for the lock or reading dh.meta: commit
        // nothing. No await between this check and starting the commit, so the
        // cleanup either sees nothing committed or waits for the commit.
        lifecycle.signal.throwIfAborted();
        committing = commitInstall(build, { channel, version });
        await committing;
      },
      { wait: true },
    );
  } finally {
    // Gone once committed.
    await build?.discard();
  }
}
