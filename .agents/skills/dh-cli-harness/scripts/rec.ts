#!/usr/bin/env bun
/**
 * Records `dh` runs for human review. See ../SKILL.md.
 *
 *   rec.ts new <dir> [--dh build|installed|channel:<name>[@<version>]|<path>] [--pass-env NAME] [--title t] [--cols n] [--rows n]
 *   rec.ts run <dir> [options] -- <argv...>
 *   rec.ts mark <dir> <step> [--verdict pass|fail|info] [--note text]
 *   rec.ts waive <dir> <target> --reason <text>
 *   rec.ts defer <dir> <target> --reason <text>
 *   rec.ts render <dir>
 *   rec.ts combine <out> [--title t] [<name>=]<dir>...
 */
import { existsSync } from "node:fs";
import {
  chmod,
  copyFile,
  mkdir,
  readdir,
  readFile,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { basename, dirname, join, resolve } from "node:path";
import { parseArgs } from "node:util";
import {
  coverage,
  gaps,
  type Manifest,
  summary,
  type Waiver,
} from "./coverage.ts";
import { type Action, record, redactEvents } from "./record.ts";
import {
  type CoverageReport,
  describeDh,
  ms,
  type ReportInput,
  renderHtml,
  renderMarkdown,
  type StepRef,
  sessionMeta,
  sessionReport,
} from "./report.ts";
import {
  type Mode,
  nextStepNumber,
  paths,
  readSession,
  readStep,
  readSteps,
  redact,
  type Session,
  type Step,
  sessionEnv,
  type Verdict,
  writeJson,
} from "./session.ts";
import { plainText } from "./terminal.ts";

const USAGE = `Usage:
  rec.ts new <dir> [--dh build|installed|channel:<name>[@<version>]|<path>] [--pass-env NAME]
                   [--title t] [--cols n] [--rows n]
  rec.ts run <dir> [--title t] [--note t] [--want-exit n] [--pipe]
                   [--stdin text | --stdin-file path]
                   [--wait-for regex] [--send keys] [--paste text] [--sleep ms]
                   [--signal SIG] ...
                   [--env K=V] [--secret K=V] [--pass-env NAME] [--redact text]
                   [--timeout s]
                   -- <argv...>
  rec.ts mark <dir> <step> [--verdict pass|fail|info] [--note text]
  rec.ts waive <dir> <target> --reason <text>
  rec.ts defer <dir> <target> --reason <text>   (the gap stays open, with the reason)
  rec.ts render <dir>     (exits 3 while any gap is unexplained)
  rec.ts combine <out> [--title t] [<name>=]<dir>...
                          (one report over several sessions of the same dh;
                           exits 3 like render)`;

class UsageError extends Error {}

function int(value: string | undefined, name: string): number | undefined {
  if (value === undefined) return undefined;
  const n = Number(value);
  if (!Number.isInteger(n)) throw new UsageError(`${name} must be an integer.`);
  return n;
}

function keyValue(s: string, flag: string): [string, string] {
  const i = s.indexOf("=");
  if (i <= 0) throw new UsageError(`${flag} takes K=V, got "${s}".`);
  return [s.slice(0, i), s.slice(i + 1)];
}

/** `\r \n \t \e \xNN \\` in `--send` text. */
function decodeEscapes(s: string): string {
  return s.replace(/\\(x[0-9a-fA-F]{2}|.)/g, (_, c: string) => {
    if (c.startsWith("x") && c.length === 3) {
      return String.fromCharCode(Number.parseInt(c.slice(1), 16));
    }
    const map: Record<string, string> = {
      r: "\r",
      n: "\n",
      t: "\t",
      e: "\x1b",
      "\\": "\\",
    };
    return map[c] ?? `\\${c}`;
  });
}

/** The repo this skill lives in: scripts → dh-cli-harness → skills → .agents → root. */
const REPO = resolve(import.meta.dir, "../../../..");
const EXE = process.platform === "win32" ? "dh.exe" : "dh";

/** Compiles the working tree's `dh` into `bin`; returns the git revision. */
async function buildInto(bin: string): Promise<string | null> {
  const out = join(bin, ".build");
  const build = Bun.spawnSync(["bun", "scripts/build.ts", out], {
    cwd: REPO,
    stderr: "pipe",
  });
  if (build.exitCode !== 0) {
    throw new Error(`bun scripts/build.ts failed:\n${build.stderr}`);
  }
  const binary = (await readdir(out)).find(
    (f) => f.startsWith("dh-") && !f.endsWith(".json"),
  );
  if (!binary) throw new Error(`No binary in ${out}.`);
  await rename(join(out, binary), join(bin, EXE));
  await rm(out, { recursive: true });
  const git = Bun.spawnSync(["git", "describe", "--always", "--dirty"], {
    cwd: REPO,
  });
  return git.exitCode === 0 ? git.stdout.toString().trim() : null;
}

/**
 * Installs a published build with the repo's install.sh, as a user on that
 * channel would get it: `<name>` for its latest build, `<name>@<version>` to pin.
 */
function installChannel(spec: string, bin: string, home: string): void {
  if (process.platform === "win32") {
    throw new UsageError("--dh channel: needs install.sh; not on Windows.");
  }
  const [channel, version] = spec.split("@", 2);
  if (!channel) throw new UsageError("--dh channel:<name>[@<version>]");
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && !k.startsWith("DH_")) env[k] = v;
  }
  Object.assign(env, {
    HOME: home,
    DH_CLI_CHANNEL: channel,
    DH_CLI_INSTALL_DIR: bin,
    DH_CLI_INSTALL_NO_MODIFY_PATH: "1",
  });
  if (version) env.DH_CLI_INSTALL_VERSION = version;
  const install = Bun.spawnSync(["sh", join(REPO, "install.sh")], {
    env,
    stdout: "pipe",
    stderr: "pipe",
  });
  if (install.exitCode !== 0) {
    throw new Error(`install.sh (${spec}) failed:\n${install.stderr}`);
  }
}

async function cmdNew(args: string[]) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      title: { type: "string" },
      cols: { type: "string" },
      rows: { type: "string" },
      dh: { type: "string" },
      "pass-env": { type: "string", multiple: true },
    },
  });
  const [dirArg] = positionals;
  if (!dirArg || positionals.length > 1)
    throw new UsageError("new takes one <dir>.");
  const dir = resolve(dirArg);
  const p = paths(dir);
  if (existsSync(p.session))
    throw new UsageError(`${dir} is already a session.`);
  await Promise.all(
    [p.config, p.home, p.steps, p.bin].map((d) =>
      mkdir(d, { recursive: true }),
    ),
  );
  const source = values.dh ?? "build";
  let revision: string | null = null;
  if (source === "build") {
    revision = await buildInto(p.bin);
  } else if (source.startsWith("channel:")) {
    installChannel(source.slice("channel:".length), p.bin, p.home);
  } else {
    // A copy, with dh.meta beside it: `dh channel use` replaces the binary
    // it runs as, and must never replace the user's.
    const from = source === "installed" ? Bun.which("dh") : resolve(source);
    if (!from || !existsSync(from)) {
      throw new UsageError(`--dh ${source}: no such dh.`);
    }
    await copyFile(from, join(p.bin, EXE));
    await chmod(join(p.bin, EXE), 0o755);
    const meta = join(dirname(from), "dh.meta");
    if (existsSync(meta)) await copyFile(meta, join(p.bin, "dh.meta"));
  }
  const session: Session = {
    title:
      values.title ?? `dh CLI session ${new Date().toISOString().slice(0, 10)}`,
    createdAt: new Date().toISOString(),
    cols: int(values.cols, "--cols") ?? 100,
    rows: int(values.rows, "--rows") ?? 30,
    platform: `${process.platform}-${process.arch}`,
    dhSource:
      ["installed", "build"].includes(source) || source.startsWith("channel:")
        ? source
        : resolve(source),
    gitRevision: revision,
    dhVersion: null,
    passEnv: values["pass-env"] ?? [],
  };
  const env = sessionEnv(dir);
  const version = Bun.spawnSync(["dh", "--version"], { env });
  session.dhVersion = version.stdout.toString().trim() || null;
  const agents = Bun.spawnSync(["dh", "agents", "-o", "json"], { env });
  if (agents.exitCode === 0) {
    await writeFile(p.manifest, agents.stdout);
  } else {
    console.error(`dh agents -o json failed; no coverage.\n${agents.stderr}`);
  }
  await writeJson(p.session, session);
  console.log(`${dir}\n${describeDh(session)}`);
}

const RUN_STRING_OPTIONS = new Set([
  "title",
  "note",
  "want-exit",
  "stdin",
  "stdin-file",
  "wait-for",
  "send",
  "paste",
  "sleep",
  "signal",
  "env",
  "secret",
  "pass-env",
  "redact",
  "timeout",
]);

/**
 * `--opt value` → `--opt=value` for string options, so a value may start with
 * a dash (`--title "--profile unknown"`, `--send "-y"`); parseArgs refuses those.
 */
function joinValues(args: string[], names: Set<string>): string[] {
  const out: string[] = [];
  for (let i = 0; i < args.length; i++) {
    const arg = args[i] ?? "";
    const next = args[i + 1];
    if (arg.startsWith("--") && names.has(arg.slice(2)) && next !== undefined) {
      out.push(`${arg}=${next}`);
      i++;
    } else {
      out.push(arg);
    }
  }
  return out;
}

async function cmdRun(args: string[]) {
  const sep = args.indexOf("--");
  if (sep < 0) throw new UsageError("run needs `-- <argv...>`.");
  const argv = args.slice(sep + 1);
  if (argv.length === 0)
    throw new UsageError("run needs a command after `--`.");
  const { values, positionals, tokens } = parseArgs({
    args: joinValues(args.slice(0, sep), RUN_STRING_OPTIONS),
    allowPositionals: true,
    tokens: true,
    options: {
      title: { type: "string" },
      note: { type: "string" },
      "want-exit": { type: "string" },
      pipe: { type: "boolean" },
      stdin: { type: "string" },
      "stdin-file": { type: "string" },
      "wait-for": { type: "string", multiple: true },
      send: { type: "string", multiple: true },
      paste: { type: "string", multiple: true },
      sleep: { type: "string", multiple: true },
      signal: { type: "string", multiple: true },
      env: { type: "string", multiple: true },
      secret: { type: "string", multiple: true },
      "pass-env": { type: "string", multiple: true },
      redact: { type: "string", multiple: true },
      timeout: { type: "string" },
    },
  });
  const [dirArg] = positionals;
  if (!dirArg || positionals.length > 1)
    throw new UsageError("run takes one <dir>.");
  const dir = resolve(dirArg);
  const session = await readSession(dir);
  const mode: Mode = values.pipe ? "pipe" : "tty";

  const actions: Action[] = [];
  for (const t of tokens) {
    if (t.kind !== "option" || t.value === undefined) continue;
    if (t.name === "wait-for")
      actions.push({ kind: "wait-for", pattern: new RegExp(t.value) });
    if (t.name === "send")
      actions.push({ kind: "send", text: decodeEscapes(t.value) });
    if (t.name === "paste")
      actions.push({ kind: "paste", text: decodeEscapes(t.value) });
    if (t.name === "sleep")
      actions.push({ kind: "sleep", ms: int(t.value, "--sleep") ?? 0 });
    if (t.name === "signal") {
      const name = (
        t.value.startsWith("SIG") ? t.value : `SIG${t.value}`
      ).toUpperCase();
      actions.push({ kind: "signal", name: name as NodeJS.Signals });
    }
  }
  if (
    mode === "pipe" &&
    actions.some((a) => a.kind === "send" || a.kind === "paste")
  ) {
    throw new UsageError("--send needs a terminal; use --stdin with --pipe.");
  }
  let stdin = values.stdin;
  if (values["stdin-file"] !== undefined)
    stdin = await readFile(values["stdin-file"], "utf8");
  if (mode === "tty" && stdin !== undefined) {
    throw new UsageError("--stdin needs --pipe; in a terminal, use --send.");
  }

  const secrets = [...(values.redact ?? [])];
  const added: Record<string, string> = {};
  for (const kv of values.env ?? []) {
    const [k, v] = keyValue(kv, "--env");
    added[k] = v;
  }
  const passed: Record<string, string> = {};
  for (const name of [...session.passEnv, ...(values["pass-env"] ?? [])]) {
    const value = process.env[name];
    if (value === undefined) {
      throw new UsageError(`--pass-env ${name}: set it where rec.ts runs.`);
    }
    passed[name] = value;
    secrets.push(value);
  }
  for (const kv of values.secret ?? []) {
    const [k, v] = keyValue(kv, "--secret");
    added[k] = v;
    secrets.push(v);
  }

  const n = await nextStepNumber(dir);
  const rec = await record({
    argv,
    env: { ...sessionEnv(dir), ...passed, ...added },
    cwd: process.cwd(),
    mode,
    cols: session.cols,
    rows: session.rows,
    stdin,
    actions,
    timeoutMs: (int(values.timeout, "--timeout") ?? 120) * 1000,
  });
  redactEvents(rec.events, secrets);
  const wantExit = int(values["want-exit"], "--want-exit");
  let verdict: Verdict = "info";
  if (rec.actionError) verdict = "fail";
  else if (wantExit !== undefined) {
    verdict = rec.exit === wantExit && !rec.timedOut ? "pass" : "fail";
  }
  const notes = [
    values.note,
    rec.actionError ? `recorder: ${rec.actionError}` : undefined,
  ];
  const note = notes.filter(Boolean).join("\n");
  const firstOutput = rec.events.find((e) => e.s === "out" || e.s === "err");
  const step: Step = {
    n,
    title: values.title,
    note: note ? redact(note, secrets) : undefined,
    verdict,
    mode,
    argv: argv.map((a) => redact(a, secrets)),
    env: Object.fromEntries(
      Object.entries(added).map(([k, v]) => [k, redact(v, secrets)]),
    ),
    cwd: process.cwd(),
    startedAt: rec.startedAt,
    firstOutputMs: firstOutput?.t ?? null,
    durationMs: rec.durationMs,
    exit: rec.exit,
    signal: rec.signal,
    timedOut: rec.timedOut,
    wantExit,
    events: rec.events,
  };
  const p = paths(dir);
  await writeJson(p.step(n), step);
  await writeFile(p.cast(n), cast(step, session));

  const [stdout, stderr] = await Promise.all([
    plainText(step.events, ["out"], session.cols, session.rows),
    plainText(step.events, ["err"], session.cols, session.rows),
  ]);
  const exitText = rec.timedOut
    ? "timed out"
    : (rec.signal ?? String(rec.exit));
  console.log(
    `step ${n} · ${mode} · exit ${exitText} · first output ${ms(step.firstOutputMs)} · total ${ms(step.durationMs)} · ${verdict}`,
  );
  if (rec.actionError) console.log(`recorder: ${rec.actionError}`);
  console.log(`--- stdout ---\n${stdout}\n--- stderr ---\n${stderr}`);
}

/** asciicast v2: both output streams as "o", typed input as "i". */
function cast(step: Step, session: Session): string {
  const header = {
    version: 2,
    width: session.cols,
    height: session.rows,
    timestamp: Math.floor(Date.parse(step.startedAt) / 1000),
    title: step.title ?? step.argv.join(" "),
  };
  const lines = [JSON.stringify(header)];
  for (const e of step.events) {
    if (e.s === "sig") continue;
    lines.push(JSON.stringify([e.t / 1000, e.s === "in" ? "i" : "o", e.d]));
  }
  return `${lines.join("\n")}\n`;
}

async function cmdMark(args: string[]) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: { verdict: { type: "string" }, note: { type: "string" } },
  });
  const [dirArg, nArg] = positionals;
  const n = int(nArg, "<step>");
  if (!dirArg || n === undefined)
    throw new UsageError("mark takes <dir> <step>.");
  const dir = resolve(dirArg);
  const step = await readStep(dir, n);
  if (values.verdict !== undefined) {
    if (!["pass", "fail", "info"].includes(values.verdict)) {
      throw new UsageError("--verdict is pass, fail or info.");
    }
    step.verdict = values.verdict as Verdict;
  }
  if (values.note !== undefined) step.note = values.note;
  await writeJson(paths(dir).step(n), step);
  console.log(
    `step ${n} · ${step.verdict}${step.note ? ` · ${step.note}` : ""}`,
  );
}

async function readWaivers(dir: string): Promise<Waiver[]> {
  const file = paths(dir).waivers;
  return existsSync(file) ? JSON.parse(await readFile(file, "utf8")) : [];
}

async function cmdWaive(args: string[]) {
  await explain(args, false);
}

async function cmdDefer(args: string[]) {
  await explain(args, true);
}

/** Records a waiver, or with `deferred` a deferral, replacing any for the same target. */
async function explain(args: string[], deferred: boolean) {
  const name = deferred ? "defer" : "waive";
  const { values, positionals } = parseArgs({
    args: joinValues(args, new Set(["reason"])),
    allowPositionals: true,
    options: { reason: { type: "string" } },
  });
  const [dirArg, target] = positionals;
  if (!dirArg || !target || !values.reason) {
    throw new UsageError(`${name} takes <dir> <target> --reason <text>.`);
  }
  const dir = resolve(dirArg);
  await readSession(dir);
  const waivers = (await readWaivers(dir)).filter((w) => w.target !== target);
  waivers.push({
    target,
    reason: values.reason,
    ...(deferred ? { deferred } : {}),
  });
  await writeJson(paths(dir).waivers, waivers);
  console.log(
    `${deferred ? "deferred" : "waived"} ${target}: ${values.reason}`,
  );
}

async function cmdRender(args: string[]) {
  const { positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {},
  });
  const [dirArg] = positionals;
  if (!dirArg) throw new UsageError("render takes <dir>.");
  const dir = resolve(dirArg);
  const p = paths(dir);
  const session = await readSession(dir);
  const steps = await readSteps(dir);
  const manifest: Manifest | undefined = existsSync(p.manifest)
    ? JSON.parse(await readFile(p.manifest, "utf8"))
    : undefined;
  let cov: CoverageReport | undefined;
  if (manifest) {
    const c = coverage(manifest, steps);
    cov = { c, g: gaps(c, await readWaivers(dir)) };
  }
  await writeReport(dir, sessionReport(session, steps, cov));
}

/** Writes report.html and report.md into `dir`, then prints the coverage summary. */
async function writeReport(dir: string, r: ReportInput): Promise<void> {
  const p = paths(dir);
  await writeFile(p.html, await renderHtml(r));
  await writeFile(p.md, await renderMarkdown(r));
  console.log(`${p.html}\n${p.md}`);
  if (!r.cov) return;
  console.log(summary(r.cov.c, r.cov.g));
  // A gap nobody explained fails the render, so it can't scroll past unnoticed.
  const g = r.cov.g;
  if (g.unexplained.length + g.stale.length + g.unknown.length > 0) {
    process.exitCode = 3;
  }
}

/** `community=cli-runs/2026-12-17-community`, or the dir alone: its name minus a leading date. */
function namedSession(arg: string): { name: string; dir: string } {
  const eq = arg.indexOf("=");
  if (eq > 0)
    return { name: arg.slice(0, eq), dir: resolve(arg.slice(eq + 1)) };
  const dir = resolve(arg);
  return { name: basename(dir).replace(/^\d{4}-\d{2}-\d{2}-/, ""), dir };
}

/**
 * One report over several sessions of the same dh: coverage merges their
 * steps and waivers, and each step keeps its session's name and number.
 */
async function cmdCombine(args: string[]) {
  const { values, positionals } = parseArgs({
    args: joinValues(args, new Set(["title"])),
    allowPositionals: true,
    options: { title: { type: "string" } },
  });
  const [outArg, ...sessionArgs] = positionals;
  if (!outArg || sessionArgs.length < 2) {
    throw new UsageError("combine takes <out> and two or more sessions.");
  }
  const inputs = await Promise.all(
    sessionArgs.map(async (arg) => {
      const { name, dir } = namedSession(arg);
      const p = paths(dir);
      if (!existsSync(p.manifest)) {
        throw new Error(`${dir} has no manifest.json.`);
      }
      return {
        name,
        session: await readSession(dir),
        steps: await readSteps(dir),
        manifest: await readFile(p.manifest, "utf8"),
        waivers: await readWaivers(dir),
      };
    }),
  );
  const names = inputs.map((i) => i.name);
  const dup = names.find((n, i) => names.indexOf(n) !== i);
  if (dup)
    throw new UsageError(`Two sessions are named ${dup}; use <name>=<dir>.`);
  const [first, ...rest] = inputs;
  if (!first) return;
  // Coverage targets come from the manifest, so every session must have run the same dh.
  for (const other of rest) {
    if (other.manifest !== first.manifest) {
      throw new Error(
        `Sessions ran different dh: ${first.name} has ${describeDh(first.session)}, ${other.name} has ${describeDh(other.session)}.`,
      );
    }
  }
  const steps: Step[] = [];
  const refs = new Map<number, StepRef>();
  for (const input of inputs) {
    for (const step of input.steps) {
      const n = steps.length + 1;
      steps.push({ ...step, n });
      refs.set(n, {
        id: `${input.name}-step-${step.n}`,
        label: `${input.name} #${step.n}`,
        cols: input.session.cols,
        rows: input.session.rows,
      });
    }
  }
  const waivers: Waiver[] = [];
  for (const w of inputs.flatMap((i) => i.waivers)) {
    if (!waivers.some((x) => x.target === w.target)) waivers.push(w);
  }
  const c = coverage(JSON.parse(first.manifest) as Manifest, steps);
  const out = resolve(outArg);
  await mkdir(out, { recursive: true });
  await writeReport(out, {
    title: values.title ?? `Combined: ${names.join(" + ")}`,
    meta: inputs.map((i) => `${i.name}: ${sessionMeta(i.session)}`),
    steps,
    cov: { c, g: gaps(c, waivers) },
    ref: (n) => refs.get(n) as StepRef,
  });
}

const COMMANDS: Record<string, (args: string[]) => Promise<void>> = {
  new: cmdNew,
  run: cmdRun,
  mark: cmdMark,
  waive: cmdWaive,
  defer: cmdDefer,
  render: cmdRender,
  combine: cmdCombine,
};

const [name, ...rest] = process.argv.slice(2);
const command = name ? COMMANDS[name] : undefined;
if (!command) {
  console.error(USAGE);
  process.exit(2);
}
try {
  await command(rest);
  process.exit(process.exitCode ?? 0);
} catch (e) {
  console.error(e instanceof Error ? e.message : String(e));
  if (e instanceof UsageError) console.error(USAGE);
  process.exit(e instanceof UsageError ? 2 : 1);
}
