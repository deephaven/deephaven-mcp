#!/usr/bin/env bun
/**
 * Shares a CLI console of DH_CLI_TEST_ENT_USER2 with DH_CLI_TEST_ENT_USER as a
 * viewer only, so the first user can see it but not administer it. `dh` can't
 * set viewers; the suite needs this for `console_forbidden`.
 *
 *   share-console.ts <shortcode>
 *
 * Reads DH_CLI_TEST_ENT_SERVER, DH_CLI_TEST_ENT_USER, DH_CLI_TEST_ENT_USER2 and
 * DH_CLI_TEST_ENT_PASSWORD2. Prints one line; exits 1 on failure.
 */
import { writeSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connectServer, signIn } from "../../../../src/actions/auth/signin.ts";

// `dh` silences console while the client libraries run; write to the fd.
const say = (fd: number, text: string) => writeSync(fd, `${text}\n`);

const [shortcode] = process.argv.slice(2);
const env = (name: string): string => {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
};

const cache = await mkdtemp(join(tmpdir(), "share-console-"));
try {
  if (!shortcode) throw new Error("Usage: share-console.ts <shortcode>");
  const viewer = env("DH_CLI_TEST_ENT_USER");
  const server = await connectServer(
    `https://${env("DH_CLI_TEST_ENT_SERVER")}`,
    "enterprise",
    cache,
  );
  const session = await signIn(server, {
    method: "password",
    username: env("DH_CLI_TEST_ENT_USER2"),
    password: env("DH_CLI_TEST_ENT_PASSWORD2"),
  });
  const client = session.enterprise?.client;
  if (!client) throw new Error("Not an Enterprise server");
  const name = `IC - dh CLI - ${shortcode}`;
  // Query configs arrive after sign-in; wait for this one.
  let serial: string | undefined;
  for (let i = 0; i < 40 && !serial; i++) {
    serial = client.getKnownConfigs().find((q) => q.name === name)?.serial;
    if (!serial) await Bun.sleep(500);
  }
  if (!serial) throw new Error(`No query named "${name}"`);
  const query = await client.getEditableQuery(serial);
  query.viewerGroups = [viewer];
  query.adminGroups = [];
  await client.saveQuery(query, false);
  say(1, `shared ${shortcode} with the test user as a viewer`);
} catch (e) {
  say(2, e instanceof Error ? e.message : String(e));
  process.exitCode = 1;
}
await rm(cache, { recursive: true, force: true });
// The client keeps sockets open; exit rather than wait for them.
process.exit(process.exitCode ?? 0);
