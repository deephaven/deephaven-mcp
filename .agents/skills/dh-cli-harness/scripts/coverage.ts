import { basename } from "node:path";
import type { Step } from "./session.ts";

/** The parts of `dh agents -o json` that coverage reads. */
export interface Manifest {
  name: string;
  version: string;
  globalOptions: ManifestOption[];
  commands: ManifestCommand[];
  errors: { code: string; exit: number; description: string }[];
}

interface ManifestOption {
  flags: string;
  description: string;
}

interface ManifestCommand {
  command: string;
  description?: string;
  options: ManifestOption[];
  commands?: ManifestCommand[];
}

/**
 * Commands with the same leaf name, description, options and subcommand
 * names are one command registered twice (`dh exec` and `dh console exec`).
 */
function aliasKey(c: ManifestCommand): string {
  const leaf = c.command.split(" ").at(-1);
  const subs = (c.commands ?? []).map((x) => x.command.split(" ").at(-1));
  return JSON.stringify([
    leaf,
    c.description,
    c.options.map((o) => o.flags),
    subs,
  ]);
}

interface OptionSpec {
  flags: string;
  names: string[];
  takesValue: boolean;
}

export interface CommandCoverage {
  command: string;
  /**
   * Other names registered for the same command (`dh exec` and
   * `dh console exec`). Each name is covered on its own.
   */
  aliases: string[];
  steps: number[];
  help: number[];
  human: number[];
  json: number[];
  flags: { flags: string; steps: number[] }[];
}

/** The gap key for `-o silent`, run on any command. */
export const SILENT = "global --output silent";

export interface Coverage {
  commands: CommandCoverage[];
  globals: { flags: string; steps: number[] }[];
  /**
   * Steps run with `-o silent`, whatever the command: silent output is shared
   * (`result()` and `note()`), so it's one target, `global --output silent`.
   */
  silent: number[];
  errors: {
    code: string;
    exit: number;
    description: string;
    steps: number[];
    /** Human-mode steps whose exit code only this error code uses. */
    byExit: number[];
  }[];
  /** dh steps whose command path matched nothing in the manifest. */
  unmatched: number[];
  /** The command each dh step ran, by step number. */
  stepCommand: Map<number, string>;
}

function parseOption(o: ManifestOption): OptionSpec {
  const names = o.flags.split(/[ ,]+/).filter((t) => t.startsWith("-"));
  return { flags: o.flags, names, takesValue: /[<[]/.test(o.flags) };
}

function flatten(commands: ManifestCommand[], out: ManifestCommand[] = []) {
  for (const c of commands) {
    out.push(c);
    flatten(c.commands ?? [], out);
  }
  return out;
}

/** The `dh` argv in a step, or undefined for a step that ran something else. */
function dhArgs(step: Step): string[] | undefined {
  const [exe, ...rest] = step.argv;
  if (!exe) return undefined;
  const name = basename(exe).replace(/\.exe$/, "");
  return name === "dh" ? rest : undefined;
}

/** JSON error codes the step wrote to stderr. */
function errorCodes(step: Step): string[] {
  const err = step.events
    .filter((e) => e.s === "err")
    .map((e) => e.d)
    .join("");
  const codes: string[] = [];
  for (const line of err.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    try {
      const obj = JSON.parse(trimmed);
      if (obj?.type === "error" && typeof obj.code === "string") {
        codes.push(obj.code);
      }
    } catch {}
  }
  return codes;
}

/**
 * The command that defines option `name` for `path`: the command itself or the
 * nearest ancestor, since subcommands inherit their parents' options.
 */
function findOption(
  specs: Map<string, OptionSpec[]>,
  path: string,
  name: string,
): { command: string; index: number } | undefined {
  for (
    let p = path;
    p.length > 0;
    p = p.slice(0, Math.max(0, p.lastIndexOf(" ")))
  ) {
    const index = specs.get(p)?.findIndex((o) => o.names.includes(name)) ?? -1;
    if (index >= 0) return { command: p, index };
    if (!p.includes(" ")) break;
  }
  return undefined;
}

export function coverage(manifest: Manifest, steps: Step[]): Coverage {
  const globals = manifest.globalOptions.map(parseOption);
  // The root command takes only global options; bare `dh` and `dh --help` count.
  const all = [
    { command: manifest.name, options: [] },
    ...flatten(manifest.commands),
  ];
  const specs = new Map(
    all.map((c) => [c.command, c.options.map(parseOption)] as const),
  );
  // One entry per command; every name it goes by maps to that entry.
  const groups = new Map<string, ManifestCommand[]>();
  for (const c of all) {
    const key = aliasKey(c);
    groups.set(key, [...(groups.get(key) ?? []), c]);
  }
  const result: Coverage = {
    commands: [],
    globals: globals.map((g) => ({ flags: g.flags, steps: [] })),
    silent: [],
    errors: manifest.errors.map((e) => ({ ...e, steps: [], byExit: [] })),
    unmatched: [],
    stepCommand: new Map(),
  };
  const byCommand = new Map<string, CommandCoverage>();
  for (const c of all) {
    const entry: CommandCoverage = {
      command: c.command,
      aliases: (groups.get(aliasKey(c)) ?? [])
        .map((x) => x.command)
        .filter((n) => n !== c.command),
      steps: [],
      help: [],
      human: [],
      json: [],
      flags: c.options.map((o) => ({ flags: o.flags, steps: [] })),
    };
    result.commands.push(entry);
    byCommand.set(c.command, entry);
  }
  const globalByName = new Map<string, number>();
  globals.forEach((g, i) => {
    for (const n of g.names) globalByName.set(n, i);
  });

  for (const step of steps) {
    const args = dhArgs(step);
    if (!args) continue;
    // Walk the args: global options anywhere, then the longest command path.
    let path = manifest.name;
    let output = "human";
    let help = false;
    const flagsUsed: string[] = [];
    const positionals: string[] = [];
    for (let i = 0; i < args.length; i++) {
      const arg = args[i] ?? "";
      if (arg === "--") break;
      if (!arg.startsWith("-") || arg === "-") {
        positionals.push(arg);
        const candidate = `${path} ${arg}`;
        if (
          positionals.length === path.split(" ").length &&
          specs.has(candidate)
        ) {
          path = candidate;
        }
        continue;
      }
      const [name = "", inline] = arg.split("=", 2);
      if (name === "-h" || name === "--help") {
        help = true;
        continue;
      }
      const g = globalByName.get(name);
      if (g !== undefined) {
        result.globals[g]?.steps.push(step.n);
        const takesValue = globals[g]?.takesValue ?? false;
        const value = takesValue && inline === undefined ? args[++i] : inline;
        if (name === "-o" || name === "--output") output = value ?? "human";
        continue;
      }
      flagsUsed.push(name);
      // An option that takes a value consumes the next arg.
      const found = findOption(specs, path, name);
      const takesValue =
        found && specs.get(found.command)?.[found.index]?.takesValue;
      if (takesValue && inline === undefined) i++;
    }
    const entry = byCommand.get(path);
    if (!entry) {
      result.unmatched.push(step.n);
      continue;
    }
    entry.steps.push(step.n);
    result.stepCommand.set(step.n, path);
    if (help) entry.help.push(step.n);
    else if (output === "json") entry.json.push(step.n);
    else if (output === "silent") result.silent.push(step.n);
    else entry.human.push(step.n);
    for (const name of flagsUsed) {
      const found = findOption(specs, path, name);
      if (found) {
        byCommand.get(found.command)?.flags[found.index]?.steps.push(step.n);
      }
    }
    const codes = errorCodes(step);
    for (const code of codes) {
      result.errors.find((e) => e.code === code)?.steps.push(step.n);
    }
    // Without a JSON error, the exit code names the error only if one code uses it.
    if (codes.length === 0 && step.exit !== null && step.exit !== 0) {
      const matching = result.errors.filter((e) => e.exit === step.exit);
      if (matching.length === 1) matching[0]?.byExit.push(step.n);
    }
  }
  return result;
}

/**
 * Why a gap has no step. A waiver closes it; a deferral (`deferred: true`)
 * leaves it open, still counted, and records why it's waiting.
 */
export interface Waiver {
  target: string;
  reason: string;
  deferred?: boolean;
}

export interface Gap {
  /** `dh auth login`, `dh auth login json`, `dh auth login --ca-cert`, `global --profile`, `code:auth_expired`. */
  key: string;
  waiver?: Waiver;
  /** An open gap's deferral, with the reason it's waiting. */
  deferral?: Waiver;
}

export interface GapReport {
  /** Open gaps, deferred ones included. */
  unexplained: Gap[];
  waived: Gap[];
  /** Waivers and deferrals whose targets are all covered now: remove them. */
  stale: Waiver[];
  /** Waivers that name nothing in the manifest. */
  unknown: Waiver[];
}

/** The long name of an option: `-o, --output <format>` → `--output`. */
export function optionName(flags: string): string {
  const names = flags.split(/[ ,]+/).filter((t) => t.startsWith("-"));
  return names.find((n) => n.startsWith("--")) ?? names[0] ?? flags;
}

/** Every coverage target, with whether a step covered it. */
function targets(c: Coverage): { key: string; covered: boolean }[] {
  const out: { key: string; covered: boolean }[] = [];
  for (const cmd of c.commands) {
    out.push({ key: cmd.command, covered: cmd.steps.length > 0 });
    out.push({ key: `${cmd.command} human`, covered: cmd.human.length > 0 });
    out.push({ key: `${cmd.command} json`, covered: cmd.json.length > 0 });
    out.push({ key: `${cmd.command} help`, covered: cmd.help.length > 0 });
    for (const f of cmd.flags) {
      out.push({
        key: `${cmd.command} ${optionName(f.flags)}`,
        covered: f.steps.length > 0,
      });
    }
  }
  for (const g of c.globals) {
    out.push({
      key: `global ${optionName(g.flags)}`,
      covered: g.steps.length > 0,
    });
  }
  out.push({ key: SILENT, covered: c.silent.length > 0 });
  for (const e of c.errors) {
    out.push({
      key: `code:${e.code}`,
      covered: e.steps.length + e.byExit.length > 0,
    });
  }
  return out;
}

/** A waiver for `dh console create` covers that command's modes and flags too. */
function waives(target: string, key: string): boolean {
  return key === target || key.startsWith(`${target} `);
}

export function gaps(c: Coverage, waivers: Waiver[]): GapReport {
  const all = targets(c);
  const report: GapReport = {
    unexplained: [],
    waived: [],
    stale: [],
    unknown: [],
  };
  for (const t of all) {
    if (t.covered) continue;
    const waiver = waivers.find((w) => waives(w.target, t.key));
    if (waiver?.deferred)
      report.unexplained.push({ key: t.key, deferral: waiver });
    else if (waiver) report.waived.push({ key: t.key, waiver });
    else report.unexplained.push({ key: t.key });
  }
  for (const w of waivers) {
    const matched = all.filter((t) => waives(w.target, t.key));
    if (matched.length === 0) report.unknown.push(w);
    else if (matched.every((t) => t.covered)) report.stale.push(w);
  }
  return report;
}

/** Counts, then the gaps that need a test or a waiver, one per line. */
export function summary(c: Coverage, g: GapReport): string {
  const ran = c.commands.filter((x) => x.steps.length > 0).length;
  const flags = c.commands.flatMap((x) => x.flags);
  const flagsHit = flags.filter((f) => f.steps.length > 0).length;
  const errorsHit = c.errors.filter(
    (e) => e.steps.length + e.byExit.length > 0,
  ).length;
  const lines = [
    `Commands: ${ran}/${c.commands.length} · Flags: ${flagsHit}/${flags.length} · Error codes: ${errorsHit}/${c.errors.length} · Waived: ${g.waived.length}`,
  ];
  if (g.unexplained.length > 0) {
    const deferred = g.unexplained.filter((gap) => gap.deferral).length;
    lines.push(
      `Open gaps (${g.unexplained.length}${deferred ? `, ${deferred} deferred` : ""}): add a step; or \`rec.ts waive\`, or \`rec.ts defer\` to keep it open, with a reason`,
    );
    for (const gap of g.unexplained) {
      lines.push(
        gap.deferral
          ? `  ${gap.key} (deferred: ${gap.deferral.reason})`
          : `  ${gap.key}`,
      );
    }
  } else {
    lines.push("No open gaps.");
  }
  const kind = (w: Waiver) => (w.deferred ? "deferral" : "waiver");
  for (const w of g.stale)
    lines.push(`Stale ${kind(w)} (now covered; remove it): ${w.target}`);
  for (const w of g.unknown)
    lines.push(`Unknown ${kind(w)} target: ${w.target}`);
  return lines.join("\n");
}
