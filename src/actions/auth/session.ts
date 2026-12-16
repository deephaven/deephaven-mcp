import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  type CommandLifecycle,
  forwardSignalsToChild,
  runLifecycleAction,
} from "../../cli/lifecycle.ts";
import { stdinForRestart } from "../../cli/stdin.ts";
import { DhError, isErrno, reasonOf } from "../../errors.ts";
import { getFormat, note } from "../../output.ts";
import { BIN, STANDALONE } from "../../version.ts";
import type { CommunityMethod } from "./community.ts";
import { keyPairOf } from "./flows.ts";
import { type KeyPair, readKeyFile } from "./keyfile.ts";
import { findByName } from "./profile.ts";
import { authActionReport } from "./reporting.ts";
import {
  candidates,
  displayServerAddress,
  type ResolvedServer,
  resolveServer,
  withPort,
} from "./resolve.ts";
import {
  connectServer,
  disconnectServer,
  type Session,
  type SignInRequest,
  signIn,
} from "./signin.ts";
import {
  type Config,
  type Credential,
  type Kind,
  type Profile,
  type State,
  Store,
} from "./store.ts";

/** Connects to `origin` and signs in; closes the connection if sign-in fails. A rejection throws `rejected`. */
async function connectAndSignIn(
  origin: string,
  kind: Kind,
  request: SignInRequest,
  cacheRoot: string,
  rejected: "auth_failed" | "auth_expired",
  lifecycle?: CommandLifecycle,
): Promise<Session> {
  const server = await connectServer(origin, kind, cacheRoot, lifecycle);
  try {
    const session = await signIn(server, request, rejected, lifecycle);
    return session;
  } catch (e) {
    disconnectServer(server);
    throw e;
  }
}

/** Set in a re-run process to the `--ca-cert` file it trusts. */
const LOADED_CA = "DH_CLI_LOADED_CA_CERT";

/** The DH_CLI_LOADED_CA_CERT this process was re-run with, if any. */
export function loadedCa(): string | undefined {
  return process.env[LOADED_CA];
}

/**
 * TLS trust is fixed at process start, so a custom CA means re-running this
 * process with `NODE_EXTRA_CA_CERTS` set. `extraArgs` carry choices already
 * made; `command` replaces this run's arguments.
 */
export async function ensureCa(
  caCert: string | undefined,
  extraArgs: string[] = [],
  command?: string[],
  lifecycle?: CommandLifecycle,
): Promise<void> {
  if (!caCert || loadedCa() === caCert) return;
  let pem: string;
  try {
    pem = await readFile(caCert, "utf8");
  } catch (e) {
    throw isErrno(e, "ENOENT")
      ? new DhError("usage", `CA certificate not found: ${caCert}`)
      : new DhError(
          "usage",
          `Can't read CA certificate ${caCert}`,
          undefined,
          reasonOf(e),
        );
  }
  // Keep CAs the user already trusts (e.g. a corporate proxy's), for updates too.
  const existing = process.env.NODE_EXTRA_CA_CERTS;
  const dir = existing ? await mkdtemp(join(tmpdir(), `${BIN}-ca-`)) : "";
  const bundle = existing ? join(dir, "ca.pem") : caCert;
  if (existing) {
    const theirs = await readFile(existing, "utf8").catch(() => "");
    await writeFile(bundle, `${theirs}\n${pem}`);
  }
  // Compiled: argv[1] is a virtual path to skip, and runtime flags are built in.
  const runtime = STANDALONE
    ? []
    : [...process.execArgv, process.argv[1] ?? ""];
  const args = command ? restartCommand(command) : process.argv.slice(2);
  const input = await stdinForRestart();
  const proc = Bun.spawn(
    [process.execPath, ...runtime, ...args, ...extraArgs],
    {
      env: { ...process.env, NODE_EXTRA_CA_CERTS: bundle, [LOADED_CA]: caCert },
      stdin: input ?? "inherit",
      stdout: "inherit",
      stderr: "inherit",
      // Avoid delivering terminal signals both directly and via the parent.
      detached: process.platform !== "win32",
    },
  );
  // The child owns cancellation; the parent forwards signals and waits for cleanup.
  const stopForwarding = forwardSignalsToChild(proc, lifecycle);
  let code: number;
  try {
    code = await proc.exited;
    if (dir) await rm(dir, { recursive: true, force: true });
  } finally {
    stopForwarding();
  }
  process.exit(code);
}

/** Preserve the effective format even if replacement arguments contain another. */
function restartCommand(command: string[]): string[] {
  const boundary = command.indexOf("--");
  const position = boundary < 0 ? command.length : boundary;
  return [
    ...command.slice(0, position),
    "--output",
    getFormat(),
    ...command.slice(position),
  ];
}

const KIND_LABEL: Record<Kind, string> = {
  enterprise: "Deephaven Enterprise",
  community: "Deephaven Community",
};

/**
 * Trusts `caCert` (re-running with `rerun` appended if it must), then finds
 * the server `input` names: a saved one, else by probing it.
 */
export async function trustAndResolveServer(
  input: string,
  servers: Config["servers"],
  caCert: string | undefined,
  rerun: string[],
  lifecycle?: CommandLifecycle,
): Promise<ResolvedServer> {
  const report = authActionReport("finding the server", input);
  return runLifecycleAction(
    lifecycle,
    report,
    trustAndResolveServerAction,
    input,
    servers,
    caCert,
    rerun,
    lifecycle,
  );
}

async function trustAndResolveServerAction(
  input: string,
  servers: Config["servers"],
  caCert: string | undefined,
  rerun: string[],
  lifecycle?: CommandLifecycle,
): Promise<ResolvedServer> {
  // A saved origin is exact; anything else expands in discovery order.
  const exact = input in servers;
  const knownOrigin = exact
    ? input
    : candidates(input)
        .map((u) => u.origin)
        .find((o) => o in servers);
  const known = knownOrigin ? servers[knownOrigin] : undefined;
  await ensureCa(caCert ?? known?.caCert, rerun, undefined, lifecycle);
  // A new CA is checked by probing.
  if (knownOrigin && known && !caCert) {
    return { origin: knownOrigin, kind: known.kind };
  }
  const found = await resolveServer(
    exact ? withPort(input) : input,
    undefined,
    lifecycle?.signal,
  );
  note(`✔ ${found.origin} (${KIND_LABEL[found.kind]})`);
  return found;
}

/**
 * The secret a saved `cred` holds, reading its env var now if it names one.
 * Undefined for credentials without a secret (keys, none).
 */
function savedSecret(cred: Credential, profile: Profile): string | undefined {
  if (cred.type === "secret") return cred.value;
  if (cred.type !== "envRef") return undefined;
  const value = env(cred.env);
  if (value === undefined) {
    throw new DhError(
      "credential_unavailable",
      `Profile "${profile.name}" needs ${cred.env} set`,
      `Set ${cred.env}, or run \`${BIN} auth login --profile ${profile.name}\`.`,
    );
  }
  if (!cred.basicToken) return value;
  const at = value.indexOf(":");
  if (at < 0 || value.slice(0, at) !== profile.user) {
    throw new DhError(
      "credential_unavailable",
      `${cred.env} must be "${profile.user}:<password>"`,
      `Fix ${cred.env}, or run \`${BIN} auth login --profile ${profile.name}\`.`,
    );
  }
  return value.slice(at + 1);
}

/** The key a saved credential signs in with: stored in it, or read from its key file. */
async function savedKeyPair(cred: Credential): Promise<KeyPair | undefined> {
  if (cred.type === "keyPair") return keyPairOf(cred);
  if (cred.type === "keyFile") return (await readKeyFile(cred.path)).keyPair;
  return undefined;
}

/** How a saved profile signs in. */
export async function signInRequestFor(
  profile: Profile,
  kind: Kind,
  cred: Credential,
): Promise<SignInRequest> {
  if (kind === "community") {
    return {
      method: profile.method as CommunityMethod,
      handler: profile.handler,
      username: profile.method === "basic" ? profile.user : undefined,
      secret: savedSecret(cred, profile),
    };
  }
  const keyPair = await savedKeyPair(cred);
  const who = { username: profile.user, operateAs: profile.operateAs };
  return keyPair
    ? { method: "private-key", ...who, keyPair }
    : {
        method: "password",
        ...who,
        password: savedSecret(cred, profile) ?? "",
      };
}

/** `DH_CLI_SERVER` + `DH_CLI_*` credentials; never touches the config directory. */
async function envSession(
  server: string,
  lifecycle?: CommandLifecycle,
): Promise<Session> {
  lifecycle?.setFailureReport({ target: displayServerAddress(server) });
  const secrets = [
    "DH_CLI_PASSWORD",
    "DH_CLI_PSK",
    "DH_CLI_PRIVATE_KEY_FILE",
    "DH_CLI_AUTH_TOKEN",
  ].filter(env);
  if (secrets.length > 1) {
    throw new DhError("usage", `Set only one of ${secrets.join(", ")}`);
  }
  await ensureCa(env("DH_CLI_CA_CERT"), [], undefined, lifecycle);
  const { origin, kind } = await runLifecycleAction(
    lifecycle,
    authActionReport("finding the server", server),
    resolveServer,
    server,
    undefined,
    lifecycle?.signal,
  );
  const request =
    kind === "enterprise"
      ? await enterpriseRequestFromEnv()
      : communityRequestFromEnv();
  // The jsapi loader makes this run's own owner-only folder inside it.
  return await connectAndSignIn(
    origin,
    kind,
    request,
    tmpdir(),
    "auth_failed",
    lifecycle,
  );
}

/** An env var's value; empty counts as unset. */
function env(name: string): string | undefined {
  return process.env[name] || undefined;
}

/** A key from `DH_CLI_PRIVATE_KEY_FILE`, else `DH_CLI_USERNAME` + `DH_CLI_PASSWORD`. */
async function enterpriseRequestFromEnv(): Promise<SignInRequest> {
  const keyFile = env("DH_CLI_PRIVATE_KEY_FILE");
  const key = keyFile ? await readKeyFile(keyFile) : undefined;
  const user = env("DH_CLI_USERNAME") ?? key?.user;
  if (!user || (!key && !env("DH_CLI_PASSWORD"))) {
    throw new DhError(
      "usage",
      "Enterprise needs DH_CLI_USERNAME with DH_CLI_PASSWORD, or DH_CLI_PRIVATE_KEY_FILE",
    );
  }
  const who = {
    username: user,
    operateAs: env("DH_CLI_OPERATE_AS") ?? key?.operateAs,
  };
  return key
    ? { method: "private-key", ...who, keyPair: key.keyPair }
    : { method: "password", ...who, password: env("DH_CLI_PASSWORD") ?? "" };
}

/** `DH_CLI_PSK`, `DH_CLI_USERNAME` + `DH_CLI_PASSWORD`, `DH_CLI_AUTH_HANDLER` + `DH_CLI_AUTH_TOKEN`, else anonymous. */
function communityRequestFromEnv(): SignInRequest {
  if (env("DH_CLI_PRIVATE_KEY_FILE")) {
    throw new DhError(
      "usage",
      "DH_CLI_PRIVATE_KEY_FILE is only for Enterprise servers",
    );
  }
  const username = env("DH_CLI_USERNAME");
  const handler = env("DH_CLI_AUTH_HANDLER");
  if (env("DH_CLI_PSK")) return { method: "psk", secret: env("DH_CLI_PSK") };
  if (env("DH_CLI_PASSWORD")) {
    if (!username)
      throw new DhError("usage", "DH_CLI_PASSWORD needs DH_CLI_USERNAME");
    return { method: "basic", username, secret: env("DH_CLI_PASSWORD") };
  }
  if (env("DH_CLI_AUTH_TOKEN")) {
    if (!handler) {
      throw new DhError("usage", "DH_CLI_AUTH_TOKEN needs DH_CLI_AUTH_HANDLER");
    }
    return { method: "custom", handler, secret: env("DH_CLI_AUTH_TOKEN") };
  }
  return { method: "anonymous" };
}

/** Signs in as the saved profile `id`; a rejection becomes `auth_expired` with a re-login hint. */
async function profileSession(
  store: Store,
  state: State,
  id: string,
  lifecycle?: CommandLifecycle,
): Promise<Session> {
  const profile = state.config.profiles[id];
  if (!profile) throw new DhError("internal", `No profile ${id}`);
  lifecycle?.setFailureReport({
    target: displayServerAddress(profile.server),
    profile: profile.name,
  });
  const server = state.config.servers[profile.server];
  const cred = state.credentials.credentials[id] ?? { type: "none" };
  await ensureCa(server?.caCert, [], undefined, lifecycle);
  const kind = server?.kind ?? "community";
  const request = await signInRequestFor(profile, kind, cred);
  try {
    const session = await connectAndSignIn(
      profile.server,
      kind,
      request,
      store.cacheDir,
      "auth_expired",
      lifecycle,
    );
    return { ...session, profileName: profile.name };
  } catch (e) {
    if (e instanceof DhError && e.code === "auth_expired") {
      throw new DhError(
        "auth_expired",
        `The server rejected the saved credentials for "${profile.name}"`,
        `Run \`${BIN} auth login --profile ${profile.name}\`.`,
        e.detail,
      );
    }
    throw e;
  }
}

/** `--profile` → `DH_CLI_PROFILE` → `DH_CLI_SERVER` → default. */
export async function requireAuth(
  profileFlag?: string,
  store = new Store(),
  lifecycle?: CommandLifecycle,
): Promise<Session> {
  const name = profileFlag ?? process.env.DH_CLI_PROFILE;
  const envServer = process.env.DH_CLI_SERVER;
  if (!name && envServer) return await envSession(envServer, lifecycle);
  const state = await store.read();
  const id = name
    ? findByName(state.config, name)?.[0]
    : state.config.defaultProfile;
  if (name && !id) {
    throw new DhError(
      "usage",
      `No profile named "${name}"`,
      `Run \`${BIN} auth\` to list profiles.`,
    );
  }
  if (!id || !state.config.profiles[id]) {
    throw new DhError(
      "auth_required",
      "You're not logged in to a Deephaven server.",
      `Run \`${BIN} auth login\` to get started.`,
    );
  }
  return await profileSession(store, state, id, lifecycle);
}

/** Signs in with `DH_CLI_SERVER` and `DH_CLI_*` credentials, bypassing profile selection. */
export async function requireEnvironmentAuth(
  lifecycle?: CommandLifecycle,
): Promise<Session> {
  const server = process.env.DH_CLI_SERVER;
  if (!server) {
    throw new DhError(
      "auth_required",
      "DH_CLI_SERVER is required for environment authentication",
      `Set DH_CLI_SERVER and matching DH_CLI_* credentials, or sign in with \`${BIN} auth login\` and use a saved profile.`,
    );
  }
  return await envSession(server, lifecycle);
}
