import { afterAll, describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { withFileLock } from "../src/actions/auth/lock.ts";
import { ERROR_CODES } from "../src/errors.ts";
import { PLATFORM } from "../src/updater.ts";
import { run, tempDir } from "./helpers.ts";

const SRC = resolve(import.meta.dir, "..", "src");

/**
 * A channel manifest's stubbed answer: a version, a 404, or a network failure.
 * `build: "fail"` makes the build's download fail; `build: "none"` leaves this
 * platform out of the manifest.
 */
type Answer =
  | string
  | 404
  | "fail"
  | { version: string; build: "fail" | "none" };

/** The stubbed build of `version`: its bytes are this text. */
const buildOf = (version: string) => `build ${version}`;
const sha256 = (text: string) =>
  createHash("sha256").update(text).digest("hex");

/**
 * Runs `dh <args>` from source in a child process as an installed `channel`
 * build (version 3.1.0) at a temp executable path, its dh.meta saying
 * `followed` and `installed` (as the install scripts write it), with every
 * `cli-channel-<name>` manifest fetch answered from `answers` (unlisted
 * channels 404). Any other manifest URL, such as `DH_CLI_UPDATE_URL`, answers
 * version 9.9.9. Each manifest's build for this platform is
 * {@link buildOf} its version. With `installDuring`, each manifest fetch first
 * installs that version, as another dh's update would: the executable and
 * dh.meta's `version`.
 * `interrupt: "download"` sends the process SIGINT 300 ms after a build
 * download; `interrupt: "commit"` sends it just before `dh.meta`'s rename
 * into place, which then waits 300 ms. With `holdLock`, this process holds the dh.meta lock while dh runs.
 * Returns the run and the executable's path.
 */
async function dh(
  args: string[],
  {
    build = "release",
    followed,
    answers = {},
    env = {},
    installed = "3.1.0",
    installDuring,
    interrupt,
    holdLock = false,
  }: {
    build?: string;
    followed?: string;
    answers?: Record<string, Answer>;
    env?: Record<string, string>;
    /** dh.meta's `version`; null leaves it out. */
    installed?: string | null;
    installDuring?: string;
    interrupt?: "download" | "commit";
    holdLock?: boolean;
  } = {},
) {
  const tmp = await tempDir("dh-channel-list-");
  dirs.push(tmp);
  const exe = join(tmp, "dh");
  await writeFile(exe, buildOf("3.1.0"));
  await writeFile(
    `${exe}.meta`,
    JSON.stringify({
      ...(followed ? { channel: followed } : {}),
      ...(installed ? { version: installed } : {}),
    }),
  );
  // The builds the stub serves, by version; a failing build is left out.
  const builds: Record<string, { text: string; sha256: string }> = {};
  for (const answer of [...Object.values(answers), "9.9.9"]) {
    if (typeof answer === "string" && answer !== "fail") {
      builds[answer] = {
        text: buildOf(answer),
        sha256: sha256(buildOf(answer)),
      };
    }
  }
  const probe = `
    import { mock } from "bun:test";
    Object.defineProperty(process, "execPath", { value: process.env.DH_TEST_EXEC_PATH });
    mock.module(${JSON.stringify(join(SRC, "version.ts"))}, () => ({
      BIN: "dh",
      CHANNEL: ${JSON.stringify(build)},
      REPOSITORY: "example/repo",
      STANDALONE: true,
      VERSION: "3.1.0",
    }));
    const answers = ${JSON.stringify(answers)};
    const builds = ${JSON.stringify(builds)};
    const installDuring = ${JSON.stringify(installDuring ?? null)};
    const interrupt = ${JSON.stringify(interrupt ?? null)};
    if (interrupt === "commit") {
      const fsp = await import("node:fs/promises");
      const rename = fsp.rename;
      mock.module("node:fs/promises", () => ({
        ...fsp,
        default: { ...fsp.default, rename: interruptedRename },
        rename: interruptedRename,
      }));
      async function interruptedRename(from, to) {
        if (String(to) === process.execPath + ".meta") {
          process.kill(process.pid, "SIGINT");
          await new Promise((r) => setTimeout(r, 300));
        }
        return rename(from, to);
      }
    }
    globalThis.fetch = async (url) => {
      const asset = /\\/builds\\/(.+)$/.exec(String(url))?.[1];
      if (asset !== undefined) {
        if (interrupt === "download") {
          setTimeout(() => process.kill(process.pid, "SIGINT"), 300);
        }
        if (builds[asset] === undefined) throw new TypeError("fetch failed");
        return new Response(builds[asset].text);
      }
      if (installDuring !== null) {
        const metaFile = process.execPath + ".meta";
        const meta = JSON.parse(await Bun.file(metaFile).text());
        await Bun.write(process.execPath, "build " + installDuring);
        await Bun.write(metaFile, JSON.stringify({ ...meta, version: installDuring }));
      }
      const name = /cli-channel-([^/]+)\\/manifest\\.json$/.exec(String(url))?.[1];
      const answer = name === undefined ? "9.9.9" : (answers[name] ?? 404);
      if (answer === "fail") throw new TypeError("fetch failed");
      if (answer === 404) return new Response(null, { status: 404 });
      const version = typeof answer === "string" ? answer : answer.version;
      const binaries =
        answer.build === "none"
          ? {}
          : { [${JSON.stringify(PLATFORM)}]: { url: "/builds/" + version, sha256: builds[version]?.sha256 ?? "0" } };
      return Response.json({ version, binaries });
    };
    await import(${JSON.stringify(join(SRC, "main.ts"))});
  `;
  // A file, not \`bun -e\`: commander reads arguments differently under -e.
  const script = join(tmp, "probe.ts");
  await writeFile(script, probe);
  const dh = () =>
    run([process.execPath, "--no-env-file", script, ...args], {
      DH_TEST_EXEC_PATH: exe,
      DH_CLI_CONFIG_DIR: join(tmp, "config"),
      DH_CLI_AUTO_UPDATE: "",
      DH_CLI_UPDATE_INTERVAL: "0",
      DH_CLI_UPDATE_URL: undefined,
      ...env,
    });
  const result = holdLock
    ? await withFileLock(`${exe}.meta.lock`, 1_000, dh)
    : await dh();
  return { ...result, exe, dir: tmp };
}

const dirs: string[] = [];
afterAll(async () => {
  await Promise.all(dirs.map((d) => rm(d, { recursive: true, force: true })));
});

const PUBLISHED = { release: "3.1.1", rc: "3.2.0-rc.3" };

describe("[channels-cli-2] dh channel", () => {
  test("lists release and rc, marking the followed one", async () => {
    const r = await dh(["channel"], { answers: PUBLISHED });
    expect(r.code, r.stderr).toBe(0);
    expect(r.stdout).toBe("● release   3.1.1\n  rc        3.2.0-rc.3\n");

    const rc = await dh(["channel"], {
      build: "rc",
      followed: "rc",
      answers: PUBLISHED,
    });
    expect(rc.stdout).toBe("  release   3.1.1\n● rc        3.2.0-rc.3\n");
  });

  test("adds the followed channel only when it is neither release nor rc", async () => {
    const r = await dh(["channel"], {
      build: "alpha-bar",
      followed: "alpha-bar",
      answers: {
        ...PUBLISHED,
        "alpha-bar": "3.2.1-alpha-bar.0",
        other: "1.0.0",
      },
    });
    expect(r.code, r.stderr).toBe(0);
    expect(r.stdout).toBe(
      "  release     3.1.1\n  rc          3.2.0-rc.3\n● alpha-bar   3.2.1-alpha-bar.0\n",
    );
  });

  test("not published, unreachable, and still exits 0", async () => {
    const r = await dh(["channel"], { answers: { release: "fail" } });
    expect(r.code, r.stderr).toBe(0);
    expect(r.stdout).toBe(
      "● release   ?\n  rc        not published\n! Couldn't check release.\n",
    );
    const json = await dh(["channel", "-o", "json"], {
      answers: { release: "fail" },
    });
    expect(JSON.parse(json.stdout).channels).toEqual([
      { channel: "release", version: null, following: true },
      { channel: "rc", version: null, following: false },
    ]);
  });

  test("DH_CLI_UPDATE_URL doesn't change the listed versions", async () => {
    const r = await dh(["channel"], {
      answers: PUBLISHED,
      env: {
        DH_CLI_UPDATE_URL: "https://updates.example.invalid/manifest.json",
      },
    });
    expect(r.stdout).toBe("● release   3.1.1\n  rc        3.2.0-rc.3\n");
  });

  test("JSON lists the rows and the running build", async () => {
    const r = await dh(["channel", "-o", "json"], {
      followed: "rc",
      answers: PUBLISHED,
    });
    expect(JSON.parse(r.stdout)).toEqual({
      channels: [
        { channel: "release", version: "3.1.1", following: false },
        { channel: "rc", version: "3.2.0-rc.3", following: true },
      ],
      build: "release",
      version: "3.1.0",
    });
  });

  test("warns when the running build is from another channel", async () => {
    const r = await dh(["channel"], { followed: "rc", answers: PUBLISHED });
    expect(r.stdout).toBe(
      "  release   3.1.1\n● rc        3.2.0-rc.3\n! Running 3.1.0 from the release channel, not rc.\n  Run `dh channel use rc` to install rc's build now.\n",
    );
    const off = await dh(["channel"], {
      followed: "rc",
      answers: PUBLISHED,
      env: { DH_CLI_AUTO_UPDATE: "off" },
    });
    expect(off.stdout).toContain("not rc; auto-update is off.");
  });
});

describe("[channels-cli-2] dh channel use", () => {
  test("follows the channel and installs its build once", async () => {
    const r = await dh(["channel", "use", "rc"], { answers: PUBLISHED });
    expect(r.code, r.stderr).toBe(0);
    expect(r.stdout).toBe("✔ Following rc\n  Updated 3.1.0 → 3.2.0-rc.3\n");
    // The auto-update after the command installs nothing more.
    expect(r.stderr).not.toContain("Updated dh");
    expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.2.0-rc.3"));
    expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
      channel: "rc",
      version: "3.2.0-rc.3",
    });
  });

  test("JSON reports from and to; equal when already current", async () => {
    // A due auto-update from DH_CLI_UPDATE_URL (9.9.9) doesn't follow it either.
    const r = await dh(["channel", "use", "rc", "-o", "json"], {
      answers: { rc: "3.1.0" },
      env: {
        DH_CLI_UPDATE_URL: "https://updates.example.invalid/manifest.json",
      },
    });
    expect(r.code, r.stderr).toBe(0);
    expect(JSON.parse(r.stdout)).toEqual({
      channel: "rc",
      from: "3.1.0",
      to: "3.1.0",
    });
    expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.1.0"));
    expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8")).channel).toBe(
      "rc",
    );
  });

  test("installs the channel's build, not DH_CLI_UPDATE_URL's", async () => {
    const r = await dh(["channel", "use", "rc", "-o", "json"], {
      answers: PUBLISHED,
      env: {
        DH_CLI_UPDATE_URL: "https://updates.example.invalid/manifest.json",
      },
    });
    expect(r.code, r.stderr).toBe(0);
    expect(JSON.parse(r.stdout).to).toBe("3.2.0-rc.3");
    expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.2.0-rc.3"));
  });

  test.each([
    ["an unpublished channel", 404, "channel_not_found", "No published build"],
    [
      "an unreachable manifest",
      "fail",
      "server_unreachable",
      "Could not check",
    ],
    [
      "a failed download",
      { version: "3.2.0-rc.3", build: "fail" },
      "server_unreachable",
      "Could not download 3.2.0-rc.3",
    ],
    [
      "no build for this platform",
      { version: "3.2.0-rc.3", build: "none" },
      "server_unreachable",
      `has no ${PLATFORM} build of 3.2.0-rc.3`,
    ],
  ] as const)("%s changes nothing", async (_, answer, code, error) => {
    // With a check due and a newer release published, no auto-update runs either.
    const r = await dh(["channel", "use", "rc", "-o", "json"], {
      followed: "release",
      answers: { release: "3.1.1", rc: answer },
    });
    expect(r.code).toBe(ERROR_CODES[code].exit);
    const report = JSON.parse(r.stderr);
    expect(report.code).toBe(code);
    expect(report.error).toContain(error);
    expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.1.0"));
    expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
      channel: "release",
      version: "3.1.0",
    });
  });

  test("another dh installing a build meanwhile changes nothing", async () => {
    // Already current when it starts, but another dh installs rc's build before the commit.
    const r = await dh(["channel", "use", "rc", "-o", "json"], {
      followed: "release",
      answers: { rc: "3.1.0" },
      installDuring: "3.2.0-rc.3",
    });
    expect(r.code).toBe(ERROR_CODES.internal.exit);
    expect(JSON.parse(r.stderr).error).toContain(
      "Another dh installed a build during the switch",
    );
    expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.2.0-rc.3"));
    expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
      channel: "release",
      version: "3.2.0-rc.3",
    });
  });

  test("an unknown installed version installs the channel's build", async () => {
    // Same version as this build, but dh.meta doesn't say what's installed.
    const r = await dh(["channel", "use", "rc"], {
      followed: "release",
      installed: null,
      answers: { rc: "3.1.0" },
    });
    expect(r.code, r.stderr).toBe(0);
    expect(r.stdout).toBe("✔ Following rc\n  Already on 3.1.0\n");
    expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
      channel: "rc",
      version: "3.1.0",
    });
  });

  // process.kill(pid, "SIGINT") ends a Windows process outright, without its handlers.
  test.skipIf(process.platform === "win32")(
    "Ctrl-C while waiting for the dh.meta lock changes nothing and leaves no staged build",
    async () => {
      const r = await dh(["channel", "use", "rc", "-o", "json"], {
        followed: "release",
        answers: PUBLISHED,
        interrupt: "download",
        holdLock: true,
      });
      expect(r.code, r.stderr).toBe(ERROR_CODES.cancelled.exit);
      expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.1.0"));
      expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
        channel: "release",
        version: "3.1.0",
      });
      const left = (await readdir(r.dir)).filter(
        (name) => name.endsWith(".new") || name.endsWith(".tmp"),
      );
      expect(left).toEqual([]);
    },
  );

  test.skipIf(process.platform === "win32")(
    "Ctrl-C during the commit finishes it before exiting",
    async () => {
      const r = await dh(["channel", "use", "rc", "-o", "json"], {
        followed: "release",
        answers: PUBLISHED,
        interrupt: "commit",
      });
      expect(r.code, r.stderr).toBe(ERROR_CODES.cancelled.exit);
      // Both renames finished: the build and the saved channel still match.
      expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.2.0-rc.3"));
      expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
        channel: "rc",
        version: "3.2.0-rc.3",
      });
      const left = (await readdir(r.dir)).filter(
        (name) => name.endsWith(".new") || name.endsWith(".tmp"),
      );
      expect(left).toEqual([]);
    },
  );

  test("rejected arguments don't auto-update either", async () => {
    // A check is due and a newer release is published.
    for (const args of [
      ["channel", "use"],
      ["channel", "use", "rc", "extra"],
    ]) {
      const r = await dh([...args, "-o", "json"], {
        followed: "release",
        answers: { release: "3.1.1" },
      });
      expect(r.code).toBe(ERROR_CODES.usage.exit);
      expect(JSON.parse(r.stderr).code).toBe("usage");
      expect(await readFile(r.exe, "utf8")).toBe(buildOf("3.1.0"));
      expect(JSON.parse(await readFile(`${r.exe}.meta`, "utf8"))).toEqual({
        channel: "release",
        version: "3.1.0",
      });
    }
  });

  test("invalid and reserved names are usage errors", async () => {
    for (const name of ["Rc", "dev"]) {
      const r = await dh(["channel", "use", name, "-o", "json"]);
      expect(r.code).toBe(2);
      expect(JSON.parse(r.stderr).code).toBe("usage");
    }
  });
});
