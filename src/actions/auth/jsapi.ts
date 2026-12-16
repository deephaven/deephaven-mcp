import { createHash } from "node:crypto";
import { rmSync, writeSync } from "node:fs";
import { mkdir, mkdtemp, realpath, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { dh } from "@deephaven/jsapi-types";
import Log, { LoggerLevel } from "@deephaven/log";
import type { EnterpriseDhType } from "@deephaven-enterprise/jsapi-nodejs";
import { debugEnabled } from "../../debug.ts";
import { DhError, describe } from "../../errors.ts";
import { isTrustedSource } from "../../net.ts";

// Both servers return auth config values as key/value pairs, but the published
// types say string[][].
// TODO: DH-24026 will narrow EnterpriseClient's type; drop that override.
declare module "@deephaven-enterprise/jsapi-types" {
  interface EnterpriseClient {
    getAuthConfigValues(): Promise<[string, string][]>;
  }
}

// TODO: DH-24027 will narrow CoreClient's type; drop that override.
declare module "@deephaven/jsapi-types" {
  namespace dh {
    interface CoreClient {
      getAuthConfigValues(): Promise<[string, string][]>;
    }
  }
}

/** The Core jsapi module (`dh`), served by Community servers and Core+ workers. */
export type CoreApi = typeof dh;

/** The Enterprise jsapi module (`iris`). */
export type EnterpriseApi = EnterpriseDhType;

const MAX_REDIRECTS = 5;

let quieted = false;

/** The client libraries log to console and leave stray rejections; keep both out of our output. */
function quietLibraries(libraryDir: string): void {
  if (quieted) return;
  quieted = true;
  const debug = debugEnabled();
  if (debug) {
    // stdout is for results, and `-o json` promises a single value there.
    for (const m of ["log", "info", "debug"] as const) {
      console[m] = console.error.bind(console);
    }
  } else {
    for (const m of [
      "log",
      "info",
      "warn",
      "error",
      "debug",
      "trace",
    ] as const) {
      console[m] = () => {};
    }
  }
  // Vendor debug logs include worker credentials, even when DH_CLI_DEBUG is set.
  // Rebind existing loggers after quieting and keep them below debug level.
  const infoLevel = LoggerLevel.INFO;
  if (infoLevel === undefined) throw new Error("Missing vendor INFO log level");
  Log.setLogLevel(Math.min(Log.level, infoLevel));
  process.on("unhandledRejection", (reason) => {
    const fromLibrary =
      !(reason instanceof Error) || String(reason.stack).includes(libraryDir);
    if (!fromLibrary) throw reason;
    if (debug) writeSync(2, `jsapi rejection: ${describe(reason)}\n`);
  });
}

/** The jsapi is code from the server, so only https or a local server may supply it. */
export function assertTrusted(url: URL): void {
  if (isTrustedSource(url)) return;
  throw new DhError(
    "server_unsupported",
    `Refusing to load client code over plain HTTP from ${url.origin}`,
    "Use https://, or a local server.",
  );
}

/** Downloads `url` to `dest`. `optional`: a 404 writes an empty file instead of failing. */
async function download(
  url: URL,
  dest: string,
  timeout: number,
  optional = false,
): Promise<void> {
  const signal = AbortSignal.timeout(timeout);
  let res: Response;
  // Redirects are followed by hand so every hop must pass `assertTrusted`.
  for (let hop = 0; ; hop++) {
    assertTrusted(url);
    try {
      res = await fetch(url, { signal, redirect: "manual" });
    } catch (e) {
      throw new DhError(
        "server_unreachable",
        `Could not fetch ${url}`,
        describe(e),
      );
    }
    const location = res.headers.get("location");
    if (res.status < 300 || res.status >= 400 || !location) break;
    await res.body?.cancel();
    if (hop === MAX_REDIRECTS) {
      throw new DhError("server_unsupported", `Too many redirects for ${url}`);
    }
    url = new URL(location, url);
  }
  if (optional && res.status === 404) {
    await res.body?.cancel();
    await writeFile(dest, "");
    return;
  }
  if (!res.ok) {
    await res.body?.cancel();
    throw new DhError(
      "server_unsupported",
      `HTTP ${res.status} fetching ${url}`,
    );
  }
  let text: string;
  try {
    text = await res.text();
  } catch (e) {
    // The timeout covers the body too; a stall after the headers lands here.
    throw new DhError(
      "server_unreachable",
      `Could not fetch ${url}`,
      describe(e),
    );
  }
  await writeFile(dest, text);
}

const runDirs = new Map<string, Promise<string>>();

/** This process's own folder under `cacheRoot`, removed on exit, so concurrent runs never share files. */
function runDir(cacheRoot: string): Promise<string> {
  let dir = runDirs.get(cacheRoot);
  if (!dir) {
    dir = (async () => {
      await mkdir(cacheRoot, { recursive: true });
      const created = await mkdtemp(join(cacheRoot, "run-"));
      process.on("exit", () => {
        try {
          rmSync(created, { recursive: true, force: true });
        } catch {
          // Best effort.
        }
      });
      // Compiled Bun binaries can't import through a symlink (macOS's /var is one).
      return await realpath(created);
    })();
    runDirs.set(cacheRoot, dir);
  }
  return dir;
}

/** This run's cache folder for `origin`'s client code. */
async function originDir(cacheRoot: string, origin: URL): Promise<string> {
  // Reversible, so two origins can never share a directory (or a cached module).
  const dir = join(await runDir(cacheRoot), encodeURIComponent(origin.origin));
  await mkdir(dir, { recursive: true });
  return dir;
}

/** The jsapi expects to run in a browser tab; give it `self`, `window` and a `location`. */
function polyfillBrowserGlobals(): void {
  // biome-ignore lint/suspicious/noExplicitAny: browser globals the jsapi expects.
  const g = globalThis as any;
  g.self = globalThis;
  g.window = globalThis;
  // Shared by every server in a run; http works for both http and https servers
  // (the VS Code extension does the same).
  g.window.location ??= new URL("http://deephaven-polyfill.localhost/");
}

/** Downloads and imports the Community jsapi (`dh`) from `origin`. */
export async function loadCommunityApi(
  origin: URL,
  cacheRoot: string,
  timeout: number,
): Promise<CoreApi> {
  return await loadCoreApi(
    new URL("/jsapi/dh-core.js", origin),
    cacheRoot,
    timeout,
  );
}

/** Downloads a Core+ worker's jsapi, preserving its proxy path. */
export async function loadCorePlusApi(
  jsApiUrl: string,
  cacheRoot: string,
  timeout: number,
): Promise<CoreApi> {
  const url = new URL(jsApiUrl);
  if (!url.pathname.endsWith("/jsapi/dh-core.js")) {
    throw new DhError("server_unsupported", "Invalid Core+ JS API URL");
  }
  return await loadCoreApi(url, cacheRoot, timeout);
}

/** Download both modules beside each other for their relative imports. */
async function loadCoreApi(
  url: URL,
  cacheRoot: string,
  timeout: number,
): Promise<CoreApi> {
  assertTrusted(url);
  const key = createHash("sha256").update(url.href).digest("hex");
  const dir = join(await runDir(cacheRoot), key);
  await mkdir(dir, { recursive: true });
  await download(url, join(dir, "dh-core.js"), timeout);
  // Removed from newer servers; the core module still imports it.
  await download(
    new URL("dh-internal.js", url),
    join(dir, "dh-internal.js"),
    timeout,
    true,
  );
  polyfillBrowserGlobals();
  quietLibraries(await runDir(cacheRoot));
  const mod = await import(pathToFileURL(join(dir, "dh-core.js")).href);
  return mod.default ?? mod;
}

const enterpriseApis = new Map<string, EnterpriseApi>();

/** Downloads and imports the Enterprise jsapi (`iris`) from `origin`. */
export async function loadEnterpriseApi(
  origin: URL,
  cacheRoot: string,
  timeout: number,
): Promise<EnterpriseApi> {
  // The script sets a global once per import, so a later server's would shadow this one's.
  const loaded = enterpriseApis.get(origin.origin);
  if (loaded) return loaded;
  assertTrusted(origin);
  const dir = await originDir(cacheRoot, origin);
  const file = join(dir, "irisapi.nocache.js");
  await download(new URL("/irisapi/irisapi.nocache.js", origin), file, timeout);
  polyfillBrowserGlobals();
  quietLibraries(await runDir(cacheRoot));
  await import(pathToFileURL(file).href);
  // biome-ignore lint/suspicious/noExplicitAny: set by the loaded script.
  const api = (globalThis as any).iris;
  enterpriseApis.set(origin.origin, api);
  return api;
}
