#!/usr/bin/env bun
/**
 * Deletes a key file's public key from the server, as DH_CLI_TEST_ENT_USER.
 * `dh` never deletes a key supplied with --private-key-file, so the suite
 * cleans up the one it made with this.
 *
 *   NO_PROXY=<host> bun --experimental-http2-fetch delete-key.ts <key file>
 *
 * The ACL write server may speak only HTTP/2, which Bun's fetch does only with
 * that flag and not through a proxy. Reads DH_CLI_TEST_ENT_SERVER,
 * DH_CLI_TEST_ENT_USER and DH_CLI_TEST_ENT_PASSWORD. Prints one line; exits 1
 * on failure.
 */
import { writeSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { deleteKey } from "../../../../src/actions/auth/enterprise.ts";
import { readKeyFile } from "../../../../src/actions/auth/keyfile.ts";
import { connectServer, signIn } from "../../../../src/actions/auth/signin.ts";

// `dh` silences console while the client libraries run; write to the fd.
const say = (fd: number, text: string) => writeSync(fd, `${text}\n`);

const env = (name: string): string => {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
};

const [path] = process.argv.slice(2);
const cache = await mkdtemp(join(tmpdir(), "delete-key-"));
try {
  if (!path) throw new Error("Usage: delete-key.ts <key file>");
  const { keyPair } = await readKeyFile(path);
  const user = env("DH_CLI_TEST_ENT_USER");
  const server = await connectServer(
    `https://${env("DH_CLI_TEST_ENT_SERVER")}`,
    "enterprise",
    cache,
  );
  const session = await signIn(server, {
    method: "password",
    username: user,
    password: env("DH_CLI_TEST_ENT_PASSWORD"),
  });
  if (!session.enterprise) throw new Error("Not an Enterprise server");
  await deleteKey(session.enterprise, user, keyPair);
  say(1, "deleted the test key on the server");
} catch (e) {
  say(2, e instanceof Error ? e.message : String(e));
  process.exitCode = 1;
}
await rm(cache, { recursive: true, force: true });
// The client keeps sockets open; exit rather than wait for them.
process.exit(process.exitCode ?? 0);
