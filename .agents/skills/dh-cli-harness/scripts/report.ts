import {
  type CommandCoverage,
  type Coverage,
  type Gap,
  type GapReport,
  optionName,
  SILENT,
  type Waiver,
} from "./coverage.ts";

/** Coverage and its gaps, as `render` computed them. */
export interface CoverageReport {
  c: Coverage;
  g: GapReport;
}

/** How the report anchors and labels a step, and the terminal it ran in. */
export interface StepRef {
  /** Anchor: `step-12`, or `community-step-12` in a combined report. */
  id: string;
  /** `#12`, or `community #12` in a combined report. */
  label: string;
  cols: number;
  rows: number;
}

/** What a report shows: one session's steps, or several sessions' combined. */
export interface ReportInput {
  title: string;
  /** Lines under the title: each session's dh and terminal. */
  meta: string[];
  /** Steps numbered uniquely; `ref` maps each number to its anchor and label. */
  steps: Step[];
  cov?: CoverageReport;
  ref: (n: number) => StepRef;
}

import type { Session, Step } from "./session.ts";
import { escapeHtml, plainText, replay } from "./terminal.ts";

/** POSIX shell quoting, so a command line can be pasted back. */
export function shellQuote(argv: string[]): string {
  return argv
    .map((a) =>
      /^[\w@%+=:,./-]+$/.test(a) ? a : `'${a.replaceAll("'", `'\\''`)}'`,
    )
    .join(" ");
}

function commandLine(step: Step): string {
  const env = Object.entries(step.env).map(
    ([k, v]) => `${k}=${shellQuote([v])}`,
  );
  return [...env, shellQuote(step.argv)].join(" ");
}

export function ms(n: number | null): string {
  if (n === null) return "—";
  return n < 1000 ? `${Math.round(n)} ms` : `${(n / 1000).toFixed(2)} s`;
}

function exitText(step: Step): string {
  if (step.timedOut) return `timed out (${step.signal ?? "killed"})`;
  if (step.signal) return step.signal;
  return String(step.exit);
}

/** Keys typed less than this far apart show as one input line. */
const TYPING_GAP_MS = 100;

/** Input as typed, one line per burst of keys, control characters spelled out. */
function inputText(step: Step): string[] {
  const lines: { t: number; last: number; text: string }[] = [];
  for (const e of step.events) {
    if (e.s === "sig") {
      lines.push({ t: e.t, last: Number.NaN, text: `[${e.d}]` });
    } else if (e.s === "in") {
      const shown = JSON.stringify(e.d).slice(1, -1).replaceAll('\\"', '"');
      const prev = lines.at(-1);
      if (prev && e.t - prev.last < TYPING_GAP_MS) {
        prev.text += shown;
        prev.last = e.t;
      } else {
        lines.push({ t: e.t, last: e.t, text: shown });
      }
    }
  }
  return lines.map((l) => `${ms(l.t).padStart(9)}  ${l.text}`);
}

const DARK_TERM =
  "background:#000; margin:10px 14px; border:1px solid #484f58; border-radius:6px; box-shadow:0 0 0 3px rgba(110,118,129,.15)";

const CSS = `
/* Light or dark from the viewer: data-theme="light"/"dark" on the root, else the system setting. */
:root { color-scheme:light dark;
  --term-bg:#1e1e1e; --term-fg:#d4d4d4;
  --page:light-dark(#f6f7f9,#0d1117); --surface:light-dark(#fff,#161b22); --head:light-dark(#f0f2f4,#21262d);
  --pre:light-dark(#f6f8fa,#0d1117); --ink:light-dark(#1f2328,#e6edf3); --muted:light-dark(#656d76,#8b949e);
  --line:light-dark(#d0d7de,#30363d); --link:light-dark(#0969da,#4493f8);
  --pass:light-dark(#1a7f37,#3fb950); --fail:light-dark(#cf222e,#f85149); --partial:light-dark(#bc4c00,#f0883e); --open:light-dark(#9a6700,#d29922);
  --pass-bg:light-dark(#1a7f37,#238636); --fail-bg:light-dark(#cf222e,#da3633); --info-bg:light-dark(#656d76,#6e7681);
  --note:light-dark(#fffbe6,#2b2611); --row-fail:light-dark(#ffebe9,#3c1618); }
:root[data-theme=light] { color-scheme:light } :root[data-theme=dark] { color-scheme:dark }
a { color:var(--link) }
* { box-sizing:border-box }
body { margin:0; background:var(--page); color:var(--ink); font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,sans-serif; }
main { max-width:1100px; margin:0 auto; padding:24px; }
h1 { font-size:22px; margin:0 0 4px } h2 { font-size:17px; margin:32px 0 8px }
.meta { color:var(--muted); font-size:13px }
table { border-collapse:collapse; width:100%; font-size:13px; background:var(--surface) }
th,td { border:1px solid var(--line); padding:4px 8px; text-align:left; vertical-align:top }
th { background:var(--head) } td.num { text-align:right; white-space:nowrap }
code, .mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:12.5px }
.badge { display:inline-flex; align-items:center; height:18px; line-height:1; vertical-align:middle; padding:0 7px; border-radius:10px; font-size:12px; font-weight:600; color:#fff; box-sizing:border-box; padding-bottom:2px }
/* Lowercase tags look low in a box sized for capitals: center on the x-height where supported, else nudge up. */
@supports (text-box: trim-both ex alphabetic) { .badge, button.filter { padding-bottom:0; text-box: trim-both ex alphabetic } }
.pass { background:var(--pass-bg) } .fail { background:var(--fail-bg) } .info { background:var(--info-bg) }
.missing { color:var(--fail) } .hit { color:var(--pass) } .partial { color:var(--partial) } .waived, a.waived { color:var(--muted) } a.deferred { color:var(--partial) }
a.badge { text-decoration:none }
button.filter { font:inherit; font-size:12px; line-height:1; font-weight:600; border:0; border-radius:10px; padding:0 7px 2px; color:#fff; cursor:pointer }
button.filter[aria-pressed="false"] { opacity:.35 }
html { overflow-y:scroll }
.filtered-out { display:none !important } .shown { color:var(--muted); font-weight:normal } tr.row-fail td { background:var(--row-fail) }
ul.failures { background:var(--surface); border:1px solid var(--line); border-left:3px solid var(--fail); border-radius:6px; padding:8px 8px 8px 28px; margin:0 }
ul.failures li { margin:4px 0 }
ul.gaps { background:var(--surface); border:1px solid var(--line); border-radius:6px; padding:8px 8px 8px 28px; margin:0 0 12px }
li.waived { color:var(--muted) }
.step { background:var(--surface); border:1px solid var(--line); border-radius:8px; margin:20px 0; overflow:hidden }
.step header { padding:10px 14px; border-bottom:1px solid var(--line); display:flex; gap:12px; align-items:center; flex-wrap:wrap }
.step header a { color:var(--muted); text-decoration:none; font-weight:600 }
.step header .title { font-weight:600 } .step header .stats { margin-left:auto; color:var(--muted); font-size:13px }
.note { padding:8px 14px; border-bottom:1px solid var(--line); background:var(--note); white-space:pre-wrap }
.term { background:var(--term-bg); color:var(--term-fg); padding:10px 0; overflow-x:auto }
/* On a dark page the terminal would blend in: set it in as a black window with a light edge. */
@media (prefers-color-scheme: dark) { :root:not([data-theme=light]) .term { ${DARK_TERM} } }
:root[data-theme=dark] .term { ${DARK_TERM} }
.term pre { margin:0; font:13px/1.35 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; width:calc(var(--cols) * 1ch + 34px) }
.term .l { display:block; white-space:pre-wrap; word-break:break-all; padding:0 14px; border-left:3px solid transparent; min-height:1.35em }
.term .l.err { border-left-color:#f14c4c; background:rgba(241,76,76,.07) }
.term .prompt { color:#6a9955 } .term .cmd { color:#fff; font-weight:600 }
.term .end { color:#8b949e; padding:6px 14px 0; display:block }
details { border-top:1px solid var(--line); padding:6px 14px } summary { cursor:pointer; color:var(--muted); font-size:13px }
details > pre { background:var(--pre); padding:8px; overflow-x:auto; margin:6px 0 }
.empty { border-top:1px solid var(--line); padding:6px 14px; color:var(--muted); font-size:13px }
.legend { font-size:12px; color:var(--muted) } .legend span { border-left:3px solid #f14c4c; padding-left:6px }
details.section { background:var(--surface); border:1px solid var(--line); border-radius:8px; margin:10px 0; padding:0 }
details.section > summary { padding:10px 14px; color:var(--ink); font-size:15px }
details.section[open] > summary { border-bottom:1px solid var(--line); position:sticky; top:0; z-index:2; background:var(--surface); border-radius:8px 8px 0 0 }
details.section [id] { scroll-margin-top:56px }
a.step-fail { color:var(--fail); font-weight:600 } .fail-count { color:var(--fail); font-weight:600 } .gap-count { color:var(--partial); font-weight:600 }
.section-body { padding:4px 14px 14px; background:var(--page) }
.mark { display:inline-block; width:1.2em; font-weight:700 } .mark.st-fail { color:var(--fail) } .mark.st-open { color:var(--open) } .mark.st-ok { color:var(--pass) }
`;

/** A page description for search, such as claude.ai's artifact search; names nothing session-specific. */
const SEARCH =
  "A terminal-style test report of a command-line tool. Collapsible sections per command show coverage of modes, flags and error codes, then recorded runs with their terminal output, exit codes and timings. Filter steps by pass, fail or info; follow links from coverage cells to the runs.";

/** Opens the collapsed sections around a link's target, so `#step-N` links work. */
const SCRIPT = `
const filters = [...document.querySelectorAll("button.filter")];
/** Hides steps whose verdict is off, and sections left with no steps. */
function applyFilter() {
  const on = new Set(filters.filter((b) => b.getAttribute("aria-pressed") === "true").map((b) => b.dataset.verdict));
  const all = on.size === filters.length;
  for (const el of document.querySelectorAll("[data-verdict]:not(button)")) el.classList.toggle("filtered-out", !on.has(el.dataset.verdict));
  for (const sec of document.querySelectorAll("details.section")) {
    const n = sec.querySelectorAll("section.step:not(.filtered-out)").length;
    sec.classList.toggle("filtered-out", !all && n === 0);
    const shown = sec.querySelector(".shown");
    if (shown) shown.textContent = all ? "" : " · " + n + " shown";
  }
}
for (const b of filters) b.addEventListener("click", () => {
  b.setAttribute("aria-pressed", b.getAttribute("aria-pressed") === "true" ? "false" : "true");
  applyFilter();
});
function openTo(hash) {
  const el = hash.length > 1 && document.getElementById(decodeURIComponent(hash.slice(1)));
  // A link to a hidden step or section clears the filter rather than going nowhere.
  if (el && el.closest(".filtered-out")) {
    for (const b of filters) b.setAttribute("aria-pressed", "true");
    applyFilter();
  }
  for (let d = el && el.closest("details"); d; d = d.parentElement && d.parentElement.closest("details")) d.open = true;
  return el;
}
document.addEventListener("click", (e) => {
  const a = e.target.closest('a[href^="#"]');
  if (a) openTo(a.getAttribute("href"));
});
addEventListener("hashchange", () => openTo(location.hash));
const target = openTo(location.hash);
if (target) target.scrollIntoView();
`;

/** A stream's text, collapsed; an empty stream is a plain line, nothing to open. */
function streamHtml(name: string, text: string): string {
  if (text === "") return `<div class="empty">${name}: empty</div>`;
  const lines = text.split("\n").length;
  return `<details><summary>${name} (${lines} line${lines === 1 ? "" : "s"})</summary><pre>${escapeHtml(text)}</pre></details>`;
}

function verdictBadge(step: Step): string {
  return `<span class="badge ${step.verdict}">${step.verdict}</span>`;
}

async function stepHtml(step: Step, r: ReportInput): Promise<string> {
  const { id, label, cols, rows } = r.ref(step.n);
  const lines = await replay(step.events, ["out", "err"], cols, rows);
  const [stdout, stderr] = await Promise.all([
    plainText(step.events, ["out"], cols, rows),
    plainText(step.events, ["err"], cols, rows),
  ]);
  const input = inputText(step);
  const want = step.wantExit === undefined ? "" : ` (want ${step.wantExit})`;
  const screen = lines
    .map((l) => `<span class="l${l.err ? " err" : ""}">${l.html}</span>`)
    .join("");
  const extra: string[] = [];
  if (input.length > 0) {
    extra.push(
      `<details open><summary>Input (${input.length})</summary><pre>${escapeHtml(input.join("\n"))}</pre></details>`,
    );
  }
  extra.push(streamHtml("stdout", stdout), streamHtml("stderr", stderr));
  return `<section class="step" id="${id}" data-verdict="${step.verdict}">
<header><a href="#${id}">${escapeHtml(label)}</a><span class="title">${escapeHtml(step.title ?? shellQuote(step.argv))}</span>${verdictBadge(step)}
<span class="stats">${step.mode} · exit ${escapeHtml(exitText(step))}${want} · first output ${ms(step.firstOutputMs)} · total ${ms(step.durationMs)}</span></header>
${step.note ? `<div class="note">${escapeHtml(step.note)}</div>` : ""}
<div class="term" style="--cols:${cols}"><pre><span class="l"><span class="prompt">$</span> <span class="cmd">${escapeHtml(commandLine(step))}</span></span>${screen}<span class="end">[exit ${escapeHtml(exitText(step))} · ${ms(step.durationMs)}]</span></pre></div>
${extra.join("\n")}
</section>`;
}

/** Step numbers with failed steps first, so a failure is the first link in its cell. */
function failedFirst(list: number[], r: ReportInput): number[] {
  const failed = new Set(
    r.steps.filter((s) => s.verdict === "fail").map((s) => s.n),
  );
  return [
    ...list.filter((n) => failed.has(n)),
    ...list.filter((n) => !failed.has(n)),
  ];
}

function steps(list: number[], r: ReportInput): string {
  const failed = new Set(
    r.steps.filter((s) => s.verdict === "fail").map((s) => s.n),
  );
  return failedFirst(list, r)
    .map((n) => {
      const { id, label } = r.ref(n);
      const cls = failed.has(n) ? ' class="step-fail" title="failed"' : "";
      return `<a href="#${id}"${cls}>${escapeHtml(label)}</a>`;
    })
    .join(" ");
}

/** The command a step ran, as `dh auth login`, or "" if it ran no dh command. */
function stepCommandOf(n: number, r: ReportInput): string {
  return r.cov?.c.stepCommand.get(n) ?? "";
}

type Explained = "waived" | "deferred";

/** The anchor of a target's entry in its section's Waived or Deferred list. */
function waivedId(key: string, kind: Explained = "waived"): string {
  return `${kind}-${key.toLowerCase().replace(/[^a-z0-9]+/g, "-")}`;
}

/** Waived and deferred targets by key, for marking them in the tables. */
type WaivedKeys = Map<string, Explained>;

function explainedKeys(g: GapReport): WaivedKeys {
  return new Map<string, Explained>([
    ...g.waived.map((gap): [string, Explained] => [gap.key, "waived"]),
    ...g.unexplained
      .filter((gap) => gap.deferral)
      .map((gap): [string, Explained] => [gap.key, "deferred"]),
  ]);
}

/**
 * A link to the target's reason: grey `waived` (closed) or orange `deferred`
 * (still open); "" if it's neither.
 */
function waivedLink(waived: WaivedKeys, key: string): string {
  const kind = waived.get(key);
  return kind
    ? `<a class="${kind}" href="#${waivedId(key, kind)}">${kind}</a>`
    : "";
}

function waiverList(list: Waiver[], label: string): string {
  return list
    .map(
      (w) =>
        `<li class="missing">${label}: <code>${escapeHtml(w.target)}</code></li>`,
    )
    .join("\n");
}

/**
 * Stale and unknown waivers, which have no row in the tables, then the
 * section's waived targets with their reasons. Open gaps show in the tables.
 */
function waiversHtml(g: GapReport): string {
  const out: string[] = [];
  if (g.stale.length + g.unknown.length > 0) {
    out.push(
      `<ul class="gaps">${waiverList(g.stale, "Stale waiver or deferral, now covered; remove it")}${waiverList(g.unknown, "Waiver or deferral names nothing in the manifest")}</ul>`,
    );
  }
  const deferred = g.unexplained.filter((gap) => gap.deferral);
  if (deferred.length > 0) {
    const items = deferred
      .map(
        (gap) =>
          `<li class="deferred" id="${waivedId(gap.key, "deferred")}"><code>${escapeHtml(gap.key)}</code> — ${escapeHtml(gap.deferral?.reason ?? "")}</li>`,
      )
      .join("\n");
    out.push(
      `<p><b>Deferred (${deferred.length})</b> <span class="meta">still open, waiting on:</span></p><ul class="gaps">${items}</ul>`,
    );
  }
  if (g.waived.length > 0) {
    const items = g.waived
      .map(
        (gap) =>
          `<li class="waived" id="${waivedId(gap.key)}"><code>${escapeHtml(gap.key)}</code> — ${escapeHtml(gap.waiver?.reason ?? "")}</li>`,
      )
      .join("\n");
    out.push(
      `<details><summary>Waived (${g.waived.length})</summary><ul class="gaps">${items}</ul></details>`,
    );
  }
  return out.join("\n");
}

/**
 * `aliased as dh object` on the original, `alias of dh console object` on the
 * shorter alias; nothing on subcommands of an aliased command, whose parent
 * carries the note.
 */
function aliasRelation(
  cmd: CommandCoverage,
  all: CommandCoverage[],
): { label: string; names: string[] } | undefined {
  if (cmd.aliases.length === 0) return undefined;
  const parent = cmd.command.slice(0, cmd.command.lastIndexOf(" "));
  if (all.find((c) => c.command === parent)?.aliases.length) return undefined;
  const words = cmd.command.split(" ").length;
  const shorter = cmd.aliases.filter((a) => a.split(" ").length < words);
  return shorter.length > 0
    ? { label: "aliased as", names: shorter }
    : { label: "alias of", names: cmd.aliases };
}

/** The section a command's coverage row is in: its top-level command. */
function commandSectionId(command: string): string {
  return sectionId(command.split(" ").slice(0, 2).join(" "));
}

function aliasNote(cmd: CommandCoverage, all: CommandCoverage[]): string {
  const rel = aliasRelation(cmd, all);
  return rel
    ? `<br><span class="meta">${rel.label} ${rel.names.map((n) => `<a href="#${commandSectionId(n)}"><code>${escapeHtml(n)}</code></a>`).join(", ")}</span>`
    : "";
}

/** Whether an unexplained gap is one of this command's own modes or flags. */
function isOwnGap(cmd: CommandCoverage, key: string): boolean {
  if (!key.startsWith(`${cmd.command} `)) return false;
  const rest = key.slice(cmd.command.length + 1);
  return (
    !rest.includes(" ") &&
    (rest.startsWith("-") || /^(human|json|help)$/.test(rest))
  );
}

/**
 * A command's row in a section's coverage table. Its name is red if no step
 * ran it, orange if one did but a mode or flag is still an unexplained gap,
 * and green otherwise.
 */
function commandRow(
  cmd: CommandCoverage,
  unexplained: Gap[],
  waived: WaivedKeys,
  all: CommandCoverage[],
  r: ReportInput,
): string {
  const missing = cmd.flags.filter((f) => f.steps.length === 0);
  const hit = cmd.flags.length - missing.length;
  let state = "hit";
  if (!cmd.steps.length)
    state = waived.get(cmd.command) === "waived" ? "waived" : "missing";
  else if (unexplained.some((g) => isOwnGap(cmd, g.key))) state = "partial";
  const mode = (list: number[], name: string) =>
    steps(list, r) || waivedLink(waived, `${cmd.command} ${name}`);
  const notUsed = missing
    .map((f) => {
      const key = `${cmd.command} ${optionName(f.flags)}`;
      const cls = waived.get(key) === "waived" ? "waived" : "missing";
      const link = waivedLink(waived, key);
      return `<span class="${cls}">${escapeHtml(f.flags)}</span>${link ? ` ${link}` : ""}`;
    })
    .join("<br>");
  return `<tr><td class="mono ${state}">${escapeHtml(cmd.command)} ${waivedLink(waived, cmd.command)}${aliasNote(cmd, all)}</td>
<td>${mode(cmd.human, "human")}</td><td>${mode(cmd.json, "json")}</td><td>${mode(cmd.help, "help")}</td>
<td class="num">${hit}/${cmd.flags.length}</td><td class="mono">${notUsed}</td></tr>`;
}

/** An uncovered target's cell: `waived`, or `<text> deferred`, or `<text>`. */
function notSeen(
  waived: WaivedKeys,
  key: string,
  text: string,
  cls: string,
): string {
  const kind = waived.get(key);
  const link = waivedLink(waived, key);
  if (kind === "waived") return link;
  return `<span class="${cls}">${text}</span>${link ? ` ${link}` : ""}`;
}

function codesTable(c: Coverage, waived: WaivedKeys, r: ReportInput): string {
  const rows = c.errors
    .map((e) => {
      const seen = e.steps.length + e.byExit.length > 0;
      const byExit = e.byExit.length
        ? ` ${steps(e.byExit, r)} <span class="meta">(by exit code)</span>`
        : "";
      // Unseen is an open gap (○), not a failure: orange, as a partly covered command.
      let state = "partial";
      if (seen) state = "hit";
      else if (waived.get(`code:${e.code}`) === "waived") state = "waived";
      return `<tr><td class="mono ${state}">${e.code}</td><td class="num">${e.exit}</td><td>${escapeHtml(e.description)}</td><td>${seen ? steps(e.steps, r) + byExit : notSeen(waived, `code:${e.code}`, "not seen", "partial")}</td></tr>`;
    })
    .join("\n");
  return `<p class="meta">From JSON error objects on stderr; for human-mode steps, from the exit code when only one error code uses it.</p>
<table><tr><th>Code</th><th>Exit</th><th>Meaning</th><th>Steps</th></tr>${rows}</table>`;
}

/**
 * The global options' rows, with `-o silent` after `--output`: a target of its
 * own, since silent output is shared by every command.
 */
function globalRows(
  c: Coverage,
): { label: string; key: string; steps: number[] }[] {
  return c.globals.flatMap((gl) => {
    const key = `global ${optionName(gl.flags)}`;
    const row = { label: gl.flags, key, steps: gl.steps };
    return key === "global --output"
      ? [row, { label: "-o silent", key: SILENT, steps: c.silent }]
      : [row];
  });
}

function globalsTable(c: Coverage, waived: WaivedKeys, r: ReportInput): string {
  const rows = globalRows(c)
    .map(
      (gl) =>
        `<tr><td class="mono">${escapeHtml(gl.label)}</td><td>${steps(gl.steps, r) || notSeen(waived, gl.key, "not used", "missing")}</td></tr>`,
    )
    .join("\n");
  return `<h3>Global options</h3><table><tr><th>Option</th><th>Steps</th></tr>${rows}</table>`;
}

/** Commands, flags and error codes covered, over the whole session. */
function totals({ c, g }: CoverageReport): string {
  const ran = c.commands.filter((x) => x.steps.length > 0).length;
  const flags = c.commands.flatMap((x) => x.flags);
  const flagsHit = flags.filter((f) => f.steps.length > 0).length;
  const codesHit = c.errors.filter(
    (e) => e.steps.length + e.byExit.length > 0,
  ).length;
  return `Commands ${ran}/${c.commands.length} · Flags ${flagsHit}/${flags.length} · Error codes ${codesHit}/${c.errors.length} · Open gaps ${g.unexplained.length} (${g.unexplained.filter((gap) => gap.deferral).length} deferred) · Waived ${g.waived.length}`;
}

const CODES = "Error codes";
const OTHER = "Other steps";

/** One collapsible part of the report: a top-level command, the error codes, or other steps. */
interface Section {
  title: string;
  steps: Step[];
  commands: CommandCoverage[];
  gaps: GapReport;
  /** For the error codes section: codes seen, and codes in the manifest. */
  codesSeen: number;
  codesTotal: number;
}

/** The section a coverage key or command path belongs to. */
function sectionOf(key: string, root: string, nouns: Set<string>): string {
  if (key.startsWith("code:")) return CODES;
  const [first, second] = key.split(" ");
  if (first === "global") return root;
  return second !== undefined && nouns.has(second) ? `${root} ${second}` : root;
}

/** For a step that isn't `dh` itself (`sh -c 'dh … | jq'`), the first top-level command it names. */
function nounInText(step: Step, root: string, nouns: Set<string>): string {
  const words = step.argv.join(" ").split(/[\s'"|;&()]+/);
  const at = words.indexOf(root);
  if (at < 0) return OTHER;
  const noun = words.slice(at + 1).find((w) => nouns.has(w));
  return noun ? `${root} ${noun}` : root;
}

function buildSections(list: Step[], cov: CoverageReport): Section[] {
  const { c, g } = cov;
  const root = c.commands[0]?.command ?? "dh";
  const nouns = new Set(
    c.commands
      .map((x) => x.command.split(" "))
      .filter((parts) => parts.length === 2)
      .map((parts) => parts[1] ?? ""),
  );
  const order = [root, ...[...nouns].map((n) => `${root} ${n}`), CODES, OTHER];
  const byTitle = new Map<string, Section>(
    order.map((title) => [
      title,
      {
        title,
        steps: [],
        commands: [],
        gaps: { unexplained: [], waived: [], stale: [], unknown: [] },
        codesSeen: c.errors.filter((e) => e.steps.length + e.byExit.length > 0)
          .length,
        codesTotal: c.errors.length,
      },
    ]),
  );
  const get = (title: string) => byTitle.get(title) as Section;
  for (const step of list) {
    const path = c.stepCommand.get(step.n);
    get(
      path === undefined
        ? nounInText(step, root, nouns)
        : sectionOf(path, root, nouns),
    ).steps.push(step);
  }
  for (const cmd of c.commands) {
    get(sectionOf(cmd.command, root, nouns)).commands.push(cmd);
  }
  for (const kind of ["unexplained", "waived"] as const) {
    for (const gap of g[kind]) {
      get(sectionOf(gap.key, root, nouns)).gaps[kind].push(gap);
    }
  }
  for (const kind of ["stale", "unknown"] as const) {
    for (const w of g[kind]) {
      get(sectionOf(w.target, root, nouns)).gaps[kind].push(w);
    }
  }
  return order
    .map(get)
    .filter(
      (sec) =>
        sec.title === CODES || sec.steps.length + sec.commands.length > 0,
    );
}

type Status = "fail" | "open" | "ok";

/** fail: a step failed. open: a gap is unexplained or a waiver is stale or unknown. ok: neither. */
function sectionStatus(sec: Section): Status {
  if (sec.steps.some((s) => s.verdict === "fail")) return "fail";
  const g = sec.gaps;
  return g.unexplained.length + g.stale.length + g.unknown.length > 0
    ? "open"
    : "ok";
}

const MARK: Record<Status, string> = { fail: "✗", open: "○", ok: "✓" };

function deferredCount(sec: Section): number {
  return sec.gaps.unexplained.filter((gap) => gap.deferral).length;
}

/** `12 steps · 1 fail · 2 gaps · 1 deferred · 3 waived` (`14/23 seen · …` for error codes), leaving out zeros. */
function sectionCounts(sec: Section, html = false): string {
  const fail = sec.steps.filter((s) => s.verdict === "fail").length;
  const open =
    sec.gaps.unexplained.length +
    sec.gaps.stale.length +
    sec.gaps.unknown.length;
  const size =
    sec.title === CODES
      ? `${sec.codesSeen}/${sec.codesTotal} seen`
      : `${sec.steps.length} step${sec.steps.length === 1 ? "" : "s"}`;
  return [
    size,
    fail && html ? `<span class="fail-count">${fail} fail</span>` : "",
    fail && !html ? `${fail} fail` : "",
    open && html
      ? `<span class="gap-count">${open} gap${open === 1 ? "" : "s"}</span>`
      : "",
    open && !html ? `${open} gap${open === 1 ? "" : "s"}` : "",
    deferredCount(sec) && html
      ? `<span class="gap-count">${deferredCount(sec)} deferred</span>`
      : "",
    deferredCount(sec) && !html ? `${deferredCount(sec)} deferred` : "",
    sec.gaps.waived.length ? `${sec.gaps.waived.length} waived` : "",
  ]
    .filter(Boolean)
    .join(" · ");
}

function sectionId(title: string): string {
  return `section-${title.toLowerCase().replace(/[^a-z0-9]+/g, "-")}`;
}

async function sectionHtml(
  sec: Section,
  cov: CoverageReport,
  r: ReportInput,
  root: string,
): Promise<string> {
  const status = sectionStatus(sec);
  const parts: string[] = [];
  const waived = explainedKeys(cov.g);
  if (sec.title !== OTHER) parts.push(waiversHtml(sec.gaps));
  if (sec.commands.length > 0) {
    parts.push(
      `<table><tr><th>Command</th><th>Human</th><th>-o json</th><th>--help</th><th>Flags</th><th>Flags not used</th></tr>${sec.commands.map((cmd) => commandRow(cmd, sec.gaps.unexplained, waived, cov.c.commands, r)).join("\n")}</table>`,
    );
  }
  if (sec.title === root) parts.push(globalsTable(cov.c, waived, r));
  if (sec.title === CODES) parts.push(codesTable(cov.c, waived, r));
  parts.push(...(await stepsHtml(sec.steps, r)));
  return `<details class="section" id="${sectionId(sec.title)}"><summary><span class="mark st-${status}">${MARK[status]}</span> <b class="mono">${escapeHtml(sec.title)}</b> <span class="meta">· ${sectionCounts(sec, true)}<span class="shown"></span></span></summary>
<div class="section-body">${parts.join("\n")}</div></details>`;
}

/** A steps table, then each step's transcript. */
async function stepsHtml(list: Step[], r: ReportInput): Promise<string[]> {
  if (list.length === 0) return [];
  const body = await Promise.all(list.map((s) => stepHtml(s, r)));
  return [
    `<h3>Steps</h3><table><tr><th>#</th><th>Title</th><th>Command</th><th>Mode</th><th>Exit</th><th>Verdict</th><th>First output</th><th>Total</th></tr>${summaryRows(list, r)}</table>`,
    ...body,
  ];
}

/** Why a step failed: its exit against the expected one, then its note. */
function failureReason(s: Step): string {
  const want = s.wantExit === undefined ? "" : ` (want ${s.wantExit})`;
  return [`exit ${exitText(s)}${want}`, s.note].filter(Boolean).join(" — ");
}

function failuresHtml(list: Step[], r: ReportInput): string {
  const failed = list.filter((s) => s.verdict === "fail");
  if (failed.length === 0) return "";
  const items = failed
    .map(
      (s) =>
        `<li>${stepCommandOf(s.n, r) ? `<b class="mono">${escapeHtml(stepCommandOf(s.n, r))}</b> · ` : ""}<a href="#${r.ref(s.n).id}">${escapeHtml(r.ref(s.n).label)} ${escapeHtml(s.title ?? shellQuote(s.argv))}</a><br><span class="meta">${escapeHtml(failureReason(s))}</span></li>`,
    )
    .join("\n");
  return `<div data-verdict="fail"><h2 id="failures">Failures</h2><ul class="failures">${items}</ul></div>`;
}

function summaryRows(list: Step[], r: ReportInput): string {
  return list
    .map(
      (s) =>
        `<tr data-verdict="${s.verdict}"${s.verdict === "fail" ? ' class="row-fail"' : ""}><td><a href="#${r.ref(s.n).id}">${escapeHtml(r.ref(s.n).label)}</a></td><td>${escapeHtml(s.title ?? "")}</td><td class="mono">${escapeHtml(shellQuote(s.argv))}</td><td>${s.mode}</td><td class="num">${escapeHtml(exitText(s))}</td><td>${verdictBadge(s)}</td><td class="num">${ms(s.firstOutputMs)}</td><td class="num">${ms(s.durationMs)}</td></tr>`,
    )
    .join("\n");
}

function counts(list: Step[]) {
  return {
    pass: list.filter((s) => s.verdict === "pass").length,
    fail: list.filter((s) => s.verdict === "fail").length,
    info: list.filter((s) => s.verdict === "info").length,
  };
}

/** `dh 3.0.0 (build of e46dd16-dirty)`, `(channel rc)`, `(installed)` or `(/path)`. */
export function describeDh(session: Session): string {
  const version = session.dhVersion ?? "dh (version unknown)";
  if (session.dhSource === "build") {
    return `${version} (build of ${session.gitRevision ?? "working tree"})`;
  }
  if (session.dhSource.startsWith("channel:")) {
    return `${version} (channel ${session.dhSource.slice("channel:".length)})`;
  }
  return `${version} (${session.dhSource})`;
}

/** One session's dh, environment, platform, terminal size and creation time. */
export function sessionMeta(session: Session): string {
  return [
    describeDh(session),
    session.passEnv.length > 0
      ? `env from recorder: ${session.passEnv.join(", ")}`
      : "",
    session.platform,
    `${session.cols}×${session.rows}`,
    `created ${session.createdAt}`,
  ]
    .filter(Boolean)
    .join(" · ");
}

/** A report of one session: steps keep their numbers. */
export function sessionReport(
  session: Session,
  steps: Step[],
  cov: CoverageReport | undefined,
): ReportInput {
  return {
    title: session.title,
    meta: [sessionMeta(session)],
    steps,
    cov,
    ref: (n) => ({
      id: `step-${n}`,
      label: `#${n}`,
      cols: session.cols,
      rows: session.rows,
    }),
  };
}

export async function renderHtml(r: ReportInput): Promise<string> {
  const { steps: list, cov } = r;
  const c = counts(list);
  const total = list.reduce((sum, s) => sum + s.durationMs, 0);
  let content: string;
  if (cov) {
    const root = cov.c.commands[0]?.command ?? "dh";
    const sections = await Promise.all(
      buildSections(list, cov).map((sec) => sectionHtml(sec, cov, r, root)),
    );
    content = `<h2 id="sections">Sections</h2>
<p class="meta">${escapeHtml(totals(cov))}${cov.c.unmatched.length ? ` · dh steps matching no command: ${steps(cov.c.unmatched, r)}` : ""}</p>
<p class="legend">✗ a step failed · ○ gaps or waivers to resolve · ✓ all steps pass, no open gaps. Red margin in a transcript = written to stderr; tty = run in a pseudo-terminal, pipe = run with pipes.</p>
${sections.join("\n")}`;
  } else {
    content = `<h2 id="steps">Steps</h2>${(await stepsHtml(list, r)).join("\n")}`;
  }
  return `<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escapeHtml(r.title)}</title>
<meta name="claude:search" content="${SEARCH}"><style>${CSS}</style></head>
<body><main>
<h1>${escapeHtml(r.title)}</h1>
${r.meta.map((line) => `<div class="meta">${escapeHtml(line)}</div>`).join("\n")}
<p>${list.length} steps · ${(["pass", "fail", "info"] as const).map((v) => `<button type="button" class="filter badge ${v}" data-verdict="${v}" aria-pressed="true" title="Show or hide ${v} steps">${c[v]} ${v}</button>`).join(" ")} · total ${ms(total)}</p>
${failuresHtml(list, r)}
${content}
</main><script>${SCRIPT}</script></body></html>
`;
}

function fence(lang: string, text: string): string {
  const longest = Math.max(
    2,
    ...[...text.matchAll(/`+/g)].map((m) => m[0].length),
  );
  const ticks = "`".repeat(longest + 1);
  return `${ticks}${lang}\n${text}\n${ticks}`;
}

function cell(s: string): string {
  return s.replaceAll("|", "\\|").replaceAll("\n", " ");
}

/** `[waived](#waived-…)`, or "" if the target isn't waived. */
function waivedLinkMd(waived: WaivedKeys, key: string): string {
  const kind = waived.get(key);
  return kind ? `[${kind}](#${waivedId(key, kind)})` : "";
}

/** {@link notSeen} for Markdown. */
function notSeenMd(waived: WaivedKeys, key: string, text: string): string {
  const link = waivedLinkMd(waived, key);
  if (waived.get(key) === "waived") return link;
  return link ? `${text} ${link}` : text;
}

function waiversMarkdown(g: GapReport): string[] {
  const out: string[] = [];
  for (const w of g.stale)
    out.push(
      `- Stale waiver or deferral, now covered; remove it: \`${w.target}\``,
    );
  for (const w of g.unknown)
    out.push(
      `- Waiver or deferral names nothing in the manifest: \`${w.target}\``,
    );
  if (out.length > 0) out.push("");
  const deferred = g.unexplained.filter((gap) => gap.deferral);
  if (deferred.length) {
    out.push(`Deferred (${deferred.length}), still open, waiting on:`, "");
    for (const gap of deferred)
      out.push(
        `- <a id="${waivedId(gap.key, "deferred")}"></a>\`${gap.key}\`: ${gap.deferral?.reason ?? ""}`,
      );
    out.push("");
  }
  if (g.waived.length) {
    out.push(`Waived (${g.waived.length}):`, "");
    for (const gap of g.waived)
      out.push(
        `- <a id="${waivedId(gap.key)}"></a>\`${gap.key}\`: ${gap.waiver?.reason ?? ""}`,
      );
    out.push("");
  }
  return out;
}

/** Markdown links to steps, failed first and marked ✗. */
function stepLinksMd(list: number[], r: ReportInput, suffix = ""): string {
  const failed = new Set(
    r.steps.filter((s) => s.verdict === "fail").map((s) => s.n),
  );
  return failedFirst(list, r)
    .map((n) => {
      const link = `[${r.ref(n).label}](#${r.ref(n).id})`;
      return `${failed.has(n) ? `**✗ ${link}**` : link}${suffix}`;
    })
    .join(" ");
}

function commandsMarkdown(
  list: CommandCoverage[],
  waived: WaivedKeys,
  all: CommandCoverage[],
  r: ReportInput,
): string[] {
  if (list.length === 0) return [];
  const links = (list: number[]) => stepLinksMd(list, r);
  return [
    "| Command | Human | json | help | Flags | Not used |",
    "| --- | --- | --- | --- | --- | --- |",
    ...list.map((cmd) => {
      const missing = cmd.flags.filter((f) => f.steps.length === 0);
      const rel = aliasRelation(cmd, all);
      const also = rel
        ? ` (${rel.label} ${rel.names.map((n) => `[\`${n}\`](#${commandSectionId(n)})`).join(", ")})`
        : "";
      const mode = (steps: number[], name: string) =>
        links(steps) || waivedLinkMd(waived, `${cmd.command} ${name}`);
      const notUsed = missing
        .map((f) =>
          [
            `\`${cell(f.flags)}\``,
            waivedLinkMd(waived, `${cmd.command} ${optionName(f.flags)}`),
          ]
            .filter(Boolean)
            .join(" "),
        )
        .join(" ");
      const name = [`\`${cmd.command}\``, waivedLinkMd(waived, cmd.command)]
        .filter(Boolean)
        .join(" ");
      return `| ${name}${also} | ${mode(cmd.human, "human")} | ${mode(cmd.json, "json")} | ${mode(cmd.help, "help")} | ${cmd.flags.length - missing.length}/${cmd.flags.length} | ${notUsed} |`;
    }),
    "",
  ];
}

function codesMarkdown(
  c: Coverage,
  waived: WaivedKeys,
  r: ReportInput,
): string[] {
  return [
    "| Error code | Exit | Steps |",
    "| --- | --- | --- |",
    ...c.errors.map((e) => {
      const seen = [
        stepLinksMd(e.steps, r),
        stepLinksMd(e.byExit, r, " (by exit)"),
      ]
        .filter(Boolean)
        .join(" ");
      return `| \`${e.code}\` | ${e.exit} | ${seen || notSeenMd(waived, `code:${e.code}`, "not seen")} |`;
    }),
    "",
  ];
}

async function stepsMarkdown(
  list: Step[],
  r: ReportInput,
  heading: string,
): Promise<string[]> {
  if (list.length === 0) return [];
  const out: string[] = [
    "| # | Title | Command | Mode | Exit | Verdict | First output | Total |",
    "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ...list.map(
      (s) =>
        `| ${stepLinksMd([s.n], r)} | ${cell(s.title ?? "")} | \`${cell(shellQuote(s.argv))}\` | ${s.mode} | ${cell(exitText(s))} | ${s.verdict === "fail" ? "**fail**" : s.verdict} | ${ms(s.firstOutputMs)} | ${ms(s.durationMs)} |`,
    ),
  ];
  for (const s of list) {
    const { id, label, cols, rows } = r.ref(s.n);
    const [stdout, stderr] = await Promise.all([
      plainText(s.events, ["out"], cols, rows),
      plainText(s.events, ["err"], cols, rows),
    ]);
    const want = s.wantExit === undefined ? "" : ` (want ${s.wantExit})`;
    out.push(
      "",
      `<a id="${id}"></a>`,
      "",
      `${heading} ${label} ${s.title ?? shellQuote(s.argv)} — ${s.verdict}`,
      "",
      `${s.mode} · exit ${exitText(s)}${want} · first output ${ms(s.firstOutputMs)} · total ${ms(s.durationMs)}`,
      "",
    );
    if (s.note) out.push(`> ${s.note.replaceAll("\n", "\n> ")}`, "");
    out.push(fence("sh", `$ ${commandLine(s)}`));
    const input = inputText(s);
    if (input.length > 0)
      out.push("", "input:", "", fence("text", input.join("\n")));
    for (const [name, text] of [
      ["stdout", stdout],
      ["stderr", stderr],
    ]) {
      out.push(
        "",
        text ? `${name}:\n\n${fence("text", text)}` : `${name}: empty`,
      );
    }
  }
  return out;
}

export async function renderMarkdown(r: ReportInput): Promise<string> {
  const { steps: list, cov } = r;
  const c = counts(list);
  const out: string[] = [
    `# ${r.title}`,
    "",
    ...r.meta.flatMap((line) => [line, ""]),
    `${list.length} steps: ${c.pass} pass, ${c.fail} fail, ${c.info} info.`,
  ];
  const failed = list.filter((s) => s.verdict === "fail");
  if (failed.length > 0) {
    out.push("", "## Failures", "");
    for (const s of failed) {
      out.push(
        `- ${stepCommandOf(s.n, r) ? `\`${stepCommandOf(s.n, r)}\` · ` : ""}[${r.ref(s.n).label} ${s.title ?? shellQuote(s.argv)}](#${r.ref(s.n).id}): ${failureReason(s).replaceAll("\n", " ")}`,
      );
    }
  }
  if (!cov) {
    out.push("", "## Steps", "", ...(await stepsMarkdown(list, r, "###")));
    return `${out.join("\n")}\n`;
  }
  const root = cov.c.commands[0]?.command ?? "dh";
  out.push(
    "",
    totals(cov),
    "",
    "✗ a step failed · ○ gaps or waivers to resolve · ✓ all steps pass, no open gaps.",
  );
  const waived = explainedKeys(cov.g);
  for (const sec of buildSections(list, cov)) {
    const status = sectionStatus(sec);
    out.push(
      "",
      `<a id="${sectionId(sec.title)}"></a>`,
      "",
      `## ${MARK[status]} ${sec.title} · ${sectionCounts(sec)}`,
      "",
    );
    if (sec.title !== OTHER) out.push(...waiversMarkdown(sec.gaps));
    out.push(...commandsMarkdown(sec.commands, waived, cov.c.commands, r));
    if (sec.title === root) {
      out.push(
        "| Global option | Steps |",
        "| --- | --- |",
        ...globalRows(cov.c).map(
          (gl) =>
            `| \`${cell(gl.label)}\` | ${stepLinksMd(gl.steps, r) || notSeenMd(waived, gl.key, "not used")} |`,
        ),
        "",
      );
    }
    if (sec.title === CODES) out.push(...codesMarkdown(cov.c, waived, r));
    out.push(...(await stepsMarkdown(sec.steps, r, "###")));
  }
  return `${out.join("\n")}\n`;
}
