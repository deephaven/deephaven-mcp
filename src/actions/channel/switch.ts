/**
 * Switching an install to another release channel: the work behind
 * `dh channel use`. Nothing here asks the user anything.
 */
import type { CommandLifecycle } from "../../cli/lifecycle.ts";
import { DhError, reasonOf } from "../../errors.ts";
import { type Staged, stageMeta, withMetaLock } from "../../install-meta.ts";
import {
  channelManifestUrl,
  download,
  executableChanged,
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
 * verifies the build if its version differs from this one, then saves the
 * channel and swaps the build together under the dh.meta lock. A failure or a
 * cancellation at any step leaves the install as it was.
 */
export async function switchChannel(
  channel: string,
  lifecycle: CommandLifecycle,
): Promise<Switched> {
  // Always the channel's own manifest: DH_UPDATE_URL redirects only auto-update.
  const url = channelManifestUrl(channel);
  const manifest = await fetchChannelManifest(channel, url, lifecycle.signal);
  const binary = await downloadBuild(channel, manifest, url, lifecycle.signal);
  await install(channel, binary, lifecycle);
  return { from: VERSION, to: manifest.version };
}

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

/** The channel's build for this platform, or undefined when its version is this one's. */
async function downloadBuild(
  channel: string,
  manifest: Manifest,
  url: URL,
  signal: AbortSignal,
): Promise<Uint8Array | undefined> {
  if (manifest.version !== VERSION && !manifest.binaries[PLATFORM]) {
    throw new DhError(
      "server_unreachable",
      `Channel ${channel} has no ${PLATFORM} build of ${manifest.version}; nothing changed`,
    );
  }
  try {
    return await download(manifest, url, signal);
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
 * Saves `channel` and swaps in `binary` (if any) together. Both files are
 * written first, so a failure there (a full disk) changes nothing; then, under
 * the dh.meta lock, two renames commit them.
 */
async function install(
  channel: string,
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
        // Cancelled while waiting for the lock: commit nothing.
        lifecycle.signal.throwIfAborted();
        // VERSION, which decided whether to download, must still describe the
        // installed build.
        if (executableChanged()) {
          throw new DhError(
            "internal",
            `Another ${BIN} replaced the executable during the switch; nothing changed`,
            `Run \`${BIN} channel use ${channel}\` again.`,
          );
        }
        committing = (async () => {
          const meta = await stageMeta({ channel });
          try {
            await build?.commit();
          } catch (e) {
            await meta.discard();
            throw e;
          }
          await meta.commit();
        })();
        await committing;
      },
      { wait: true },
    );
  } finally {
    // Gone once committed.
    await build?.discard();
  }
}
