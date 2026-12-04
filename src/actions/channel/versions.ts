/**
 * Reading release channels' current versions: the network side of
 * `dh channel`. Nothing here asks the user anything.
 */
import { channelManifestUrl, fetchManifest, HttpError } from "../../updater.ts";

/**
 * A channel's current version, or why there is none: `not-published` when its
 * manifest is a 404, `unknown` on any other failure.
 */
export type ChannelVersion =
  | { status: "published"; version: string }
  | { status: "not-published" | "unknown"; version: null };

/**
 * Fetches `channel`'s manifest (the channel release's own, ignoring
 * `DH_UPDATE_URL`) and returns its version. Never throws, except when
 * `signal` is aborted.
 */
export async function channelVersion(
  channel: string,
  signal: AbortSignal,
): Promise<ChannelVersion> {
  try {
    const { version } = await fetchManifest(
      channelManifestUrl(channel),
      signal,
    );
    return { status: "published", version };
  } catch (e) {
    signal.throwIfAborted();
    const notFound = e instanceof HttpError && e.status === 404;
    return { status: notFound ? "not-published" : "unknown", version: null };
  }
}
