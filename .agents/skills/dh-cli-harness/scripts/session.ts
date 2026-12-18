import { existsSync } from "node:fs";
import { mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { delimiter, join, resolve } from "node:path";

export type Stream = "out" | "err" | "in" | "sig";
export type Verdict = "pass" | "fail" | "info";
export type Mode = "tty" | "pipe";

/** One recorded chunk; `t` is ms since spawn. */
export interface StepEvent {
  t: number;
  s: Stream;
  d: string;
}

export interface Step {
  n: number;
  title?: string;
  note?: string;
  verdict: Verdict;
  mode: Mode;
  argv: string[];
  /** Variables the step added to the session environment, redacted. */
  env: Record<string, string>;
  cwd: string;
  startedAt: string;
  firstOutputMs: number | null;
  durationMs: number;
  exit: number | null;
  signal: string | null;
  timedOut: boolean;
  wantExit?: number;
  events: StepEvent[];
}

export interface Session {
  title: string;
  createdAt: string;
  cols: number;
  rows: number;
  platform: string;
  /**
   * Where the session's `<dir>/bin/dh` came from: `build` (compiled from the
   * working tree), `installed` (a copy of the `dh` on PATH), or a binary's path.
   */
  dhSource: string;
  /** `git describe --always --dirty` of the tree, for `build`. */
  gitRevision: string | null;
  /** What `dh --version` printed. */
  dhVersion: string | null;
  /**
   * Variables every step copies from the recorder's environment and redacts.
   * Only names are stored; values never reach disk.
   */
  passEnv: string[];
}

export const paths = (dir: string) => ({
  session: join(dir, "session.json"),
  manifest: join(dir, "manifest.json"),
  waivers: join(dir, "waivers.json"),
  config: join(dir, "config"),
  home: join(dir, "home"),
  bin: join(dir, "bin"),
  steps: join(dir, "steps"),
  step: (n: number) => join(dir, "steps", `${String(n).padStart(3, "0")}.json`),
  cast: (n: number) => join(dir, "steps", `${String(n).padStart(3, "0")}.cast`),
  html: join(dir, "report.html"),
  md: join(dir, "report.md"),
});

export async function readSession(dir: string): Promise<Session> {
  const file = paths(dir).session;
  if (!existsSync(file)) {
    throw new Error(
      `${dir} is not a session; run \`rec.ts new ${dir}\` first.`,
    );
  }
  return JSON.parse(await readFile(file, "utf8"));
}

export async function writeJson(file: string, value: unknown): Promise<void> {
  await writeFile(file, `${JSON.stringify(value, null, 2)}\n`);
}

export async function readSteps(dir: string): Promise<Step[]> {
  const stepsDir = paths(dir).steps;
  if (!existsSync(stepsDir)) return [];
  const files = (await readdir(stepsDir)).filter((f) => f.endsWith(".json"));
  const steps = await Promise.all(
    files.map(async (f) =>
      JSON.parse(await readFile(join(stepsDir, f), "utf8")),
    ),
  );
  return (steps as Step[]).sort((a, b) => a.n - b.n);
}

export async function readStep(dir: string, n: number): Promise<Step> {
  const file = paths(dir).step(n);
  if (!existsSync(file)) throw new Error(`No step ${n} in ${dir}.`);
  return JSON.parse(await readFile(file, "utf8"));
}

export async function nextStepNumber(dir: string): Promise<number> {
  await mkdir(paths(dir).steps, { recursive: true });
  const steps = await readSteps(dir);
  return (steps.at(-1)?.n ?? 0) + 1;
}

/**
 * The environment every step runs in: isolated config and home, no
 * auto-update, and none of the recorder's `DH_*` variables.
 */
export function sessionEnv(dir: string): Record<string, string> {
  const p = paths(resolve(dir));
  const env: Record<string, string> = {};
  // The user's DH_* settings stay out; a step names what it needs.
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && !k.startsWith("DH_")) env[k] = v;
  }
  env.HOME = p.home;
  env.DH_CLI_CONFIG_DIR = p.config;
  env.DH_CLI_AUTO_UPDATE = "off";
  env.TERM = "xterm-256color";
  // The session's own dh comes first, so `dh` in a step is always it.
  env.PATH = `${p.bin}${delimiter}${env.PATH ?? ""}`;
  return env;
}

const PEM_KEY =
  /-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----/g;

export interface SecretRange {
  start: number;
  end: number;
  replacement: string;
}

/** Where `text` holds a secret or a PEM private key, sorted and non-overlapping. */
export function secretRanges(text: string, secrets: string[]): SecretRange[] {
  const found: SecretRange[] = [];
  for (const m of text.matchAll(PEM_KEY)) {
    found.push({
      start: m.index,
      end: m.index + m[0].length,
      replacement: "[REDACTED PRIVATE KEY]",
    });
  }
  for (const secret of secrets) {
    if (secret.length === 0) continue;
    for (
      let i = text.indexOf(secret);
      i >= 0;
      i = text.indexOf(secret, i + 1)
    ) {
      found.push({
        start: i,
        end: i + secret.length,
        replacement: "[REDACTED]",
      });
    }
  }
  found.sort((a, b) => a.start - b.start || b.end - a.end);
  const merged: SecretRange[] = [];
  for (const r of found) {
    const last = merged.at(-1);
    if (last && r.start < last.end) last.end = Math.max(last.end, r.end);
    else merged.push({ ...r });
  }
  return merged;
}

/** `text` with every secret and PEM private key replaced. */
export function redact(text: string, secrets: string[]): string {
  let out = "";
  let pos = 0;
  for (const r of secretRanges(text, secrets)) {
    out += text.slice(pos, r.start) + r.replacement;
    pos = r.end;
  }
  return out + text.slice(pos);
}
