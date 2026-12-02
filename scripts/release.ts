/**
 * Builds every target for a versioned GitHub release:
 * `bun run release <tag> [outDir]`, where `<tag>` is `cli-vX.Y.Z` or
 * `cli-vX.Y.Z-<channel>.<build>`; the version and channel come from it.
 */
import { readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import pkg from "../package.json" with { type: "json" };
import { parseTag } from "../src/channel.ts";
import { releasesUrl } from "../src/updater.ts";
import { build, darwinSigner, TARGETS } from "./build.ts";

const ROOT = resolve(import.meta.dir, "..");
const [tag, out] = process.argv.slice(2);
// Set by GitHub Actions, so a fork's release installs and updates from the fork.
const repository = process.env.GITHUB_REPOSITORY ?? pkg.repository;

const parsed = tag ? parseTag(tag) : undefined;
if (!parsed) {
  console.error(`Not a CLI release tag: ${tag ?? "(none)"}`);
  process.exit(1);
}
if (!darwinSigner()) {
  console.error(
    "The darwin binaries must be re-signed: run on macOS, or put rcodesign on PATH.",
  );
  process.exit(1);
}

const outDir = resolve(out ?? join(ROOT, "dist"));
// Tagged URLs, so a release published mid-update can't mix binaries.
await build(outDir, {
  version: parsed.version,
  channel: parsed.channel,
  repository,
  targets: TARGETS,
  baseUrl: `${releasesUrl(repository)}/download/${tag}/`,
});

const upstream = `github.com/${pkg.repository}`;
// The scripts declare the command name once, as `BIN=` / `$bin =`.
const binLine = {
  "install.sh": [/^BIN=.*$/m, `BIN=${pkg.name}`],
  "install.ps1": [/^ {2}\$bin = .*$/m, `  $bin = '${pkg.name}'`],
} as const;
for (const [name, [pattern, line]] of Object.entries(binLine)) {
  const script = await readFile(join(ROOT, name), "utf8");
  if (!script.includes(upstream)) {
    throw new Error(`${name} does not reference ${upstream}`);
  }
  if (!pattern.test(script)) {
    throw new Error(`${name} does not declare the command name`);
  }
  await writeFile(
    join(outDir, name),
    script
      .replaceAll(upstream, `github.com/${repository}`)
      .replace(pattern, () => line),
  );
}
console.log(`release assets for ${repository} ${tag} in ${outDir}`);
