import { expect, test } from "bun:test";
import { join } from "node:path";
import { CLI, run, tempDir } from "./helpers.ts";

const server = process.env.DH_TEST_DHE_URL ?? "";
const user = process.env.DH_TEST_DHE_USERNAME ?? "";
const password = process.env.DH_TEST_DHE_PASSWORD ?? "";

test.skipIf(!server || !user || !password)(
  "enterprise: discover and inspect persistent queries through the CLI",
  async () => {
    const dir = join(await tempDir("dh-dhe-pq-"), "cli");
    const env = {
      DH_CLI_CONFIG_DIR: dir,
      DH_CLI_AUTO_UPDATE: "off",
      DH_CLI_PROFILE: undefined,
      DH_CLI_SERVER: server,
      DH_CLI_USERNAME: user,
      DH_CLI_PASSWORD: password,
      DH_CLI_PSK: undefined,
      DH_CLI_AUTH_TOKEN: undefined,
      DH_CLI_PRIVATE_KEY_FILE: undefined,
      DH_CLI_OPERATE_AS: undefined,
    };
    const list = await run(
      [...CLI, "pq", "--preview", "all", "-o", "json"],
      env,
    );
    expect(list.code, list.stderr).toBe(0);
    const result = JSON.parse(list.stdout) as {
      items: { serial: string; name: string }[];
      total_items: number;
      selected_index: number | null;
    };
    expect(result.items).toHaveLength(result.total_items);
    expect(result.selected_index).toBeNull();
    const first = result.items[0];
    if (!first) return;
    const use = await run(
      [...CLI, "pq", "use", first.serial, "-o", "json"],
      env,
    );
    expect(use.code, use.stderr).toBe(0);
    expect(use.stdout).toBe("");
    const detail = await run(
      [...CLI, "pq", "detail", "--fields", "name,serial", "-o", "json"],
      env,
    );
    expect(detail.code, detail.stderr).toBe(0);
    expect(JSON.parse(detail.stdout)).toMatchObject({
      name: first.name,
      serial: first.serial,
    });
    const selected = await run(
      [...CLI, "pq", "--head", "1", "-o", "json"],
      env,
    );
    expect(selected.code, selected.stderr).toBe(0);
    expect(JSON.parse(selected.stdout).selected_index).toBe(0);
  },
  120_000,
);
