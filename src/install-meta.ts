/**
 * The install metadata file: `<exe>.meta` beside the executable (`dh.meta`,
 * `dh.exe.meta`), a JSON object of install-level data. The install scripts
 * write it too, so its format is a contract with them.
 */
import { readFile, rename, rm, writeFile } from "node:fs/promises";
import { valid } from "semver";
import { tryWithFileLock, withFileLock } from "./actions/auth/lock.ts";
import { isChannel, RELEASE_CHANNEL } from "./channel.ts";
import { debug } from "./output.ts";

/** What the CLI reads from the file; unknown keys are kept on every write. */
export interface InstallMeta {
  /** The channel this install follows. */
  channel?: string;
  /** When the updater last checked, as an ISO 8601 string. */
  lastUpdateCheck?: string;
  /**
   * The installed build's version, saved with every install and swap.
   * Undefined if unknown, which makes the next check install the channel's build.
   */
  version?: string;
  [key: string]: unknown;
}

/** `<exe>.meta`, named after the running executable. */
export const metaPath = (): string => `${process.execPath}.meta`;

const LOCK_WAIT_MS = 10_000;

/**
 * Runs `fn` holding the file's cross-process lock (`<path>.lock`). Every change
 * to the file, and every replacement of the executable, happens under it.
 * With `wait: false`, returns undefined without running `fn` if another
 * process holds it.
 */
export async function withMetaLock<T>(
  fn: () => Promise<T>,
  { wait }: { wait: boolean },
  path = metaPath(),
): Promise<T | undefined> {
  const lock = `${path}.lock`;
  if (wait) return await withFileLock(lock, LOCK_WAIT_MS, fn);
  const result = await tryWithFileLock(lock, async () => ({
    value: await fn(),
  }));
  if (!result) debug(`${lock} is busy; skipping`);
  return result?.value;
}

/**
 * The file's contents, or `{}` if it is missing or unusable (unparseable, not
 * an object, or an invalid `channel`). A `version` that isn't valid semver is
 * left out, as unknown. Never throws.
 */
export async function readMeta(path = metaPath()): Promise<InstallMeta> {
  let text: string;
  try {
    text = await readFile(path, "utf8");
  } catch {
    return {};
  }
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value !== "object" || value === null || Array.isArray(value)) {
      throw new Error("not a JSON object");
    }
    const meta = value as InstallMeta;
    if (
      meta.channel !== undefined &&
      (typeof meta.channel !== "string" || !isChannel(meta.channel))
    ) {
      throw new Error(`invalid channel ${JSON.stringify(meta.channel)}`);
    }
    if (
      meta.version !== undefined &&
      (typeof meta.version !== "string" || !valid(meta.version))
    ) {
      debug(`ignoring version ${JSON.stringify(meta.version)} in ${path}`);
      const { version: _, ...rest } = meta;
      return rest;
    }
    return meta;
  } catch (e) {
    debug(`ignoring ${path}: ${(e as Error).message}`);
    return {};
  }
}

/** The channel to follow: the saved one, else `release`. */
export function followedChannel(meta: InstallMeta): string {
  return meta.channel ?? RELEASE_CHANNEL;
}

/** A file written beside its target, ready to rename into place. */
export interface Staged {
  /** Renames it into place. */
  commit(): Promise<void>;
  /** Deletes it; does nothing once committed. */
  discard(): Promise<void>;
}

/**
 * Writes the file's next contents, `changes` over the current keys, to a temp
 * file beside it. An unusable file is replaced with a fresh object. The caller
 * must hold {@link withMetaLock} until it commits.
 */
export async function stageMeta(
  changes: Partial<InstallMeta>,
  path = metaPath(),
): Promise<Staged> {
  const next = { ...(await readMeta(path)), ...changes };
  // Per-process name, so concurrent writers never rename each other's file.
  const tmp = `${path}.${process.pid}.tmp`;
  const discard = () => rm(tmp).catch(() => {});
  try {
    await writeFile(tmp, `${JSON.stringify(next, null, 2)}\n`);
  } catch (e) {
    await discard();
    throw e;
  }
  return {
    discard,
    async commit() {
      try {
        await rename(tmp, path);
      } catch (e) {
        await discard();
        throw e;
      }
    },
  };
}

/**
 * Swaps in `build` (if any) and sets `changes` in the file together: the
 * file's temp copy is written first, then both are renamed into place. If the
 * build's rename fails, the file is left as it was. The caller must hold
 * {@link withMetaLock}.
 */
export async function commitInstall(
  build: Staged | undefined,
  changes: Partial<InstallMeta>,
  path = metaPath(),
): Promise<void> {
  const meta = await stageMeta(changes, path);
  try {
    await build?.commit();
  } catch (e) {
    await meta.discard();
    throw e;
  }
  await meta.commit();
}

/** Sets `changes` in the file, keeping every other key. The caller must hold {@link withMetaLock}. */
export async function writeMeta(
  changes: Partial<InstallMeta>,
  path = metaPath(),
): Promise<void> {
  await (await stageMeta(changes, path)).commit();
}

/** {@link writeMeta} under the lock; with `wait: false`, skipped if the lock is busy. */
export async function updateMeta(
  changes: Partial<InstallMeta>,
  { wait }: { wait: boolean },
  path = metaPath(),
): Promise<void> {
  await withMetaLock(() => writeMeta(changes, path), { wait }, path);
}
