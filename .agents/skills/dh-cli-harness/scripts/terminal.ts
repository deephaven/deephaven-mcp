import { type IBufferCell, Terminal } from "@xterm/headless";
import type { StepEvent, Stream } from "./session.ts";

const SCROLLBACK = 10_000;

/** xterm's default 16-color palette, then the 6x6x6 cube and grayscale ramp. */
const PALETTE: string[] = (() => {
  const base = [
    "#2e3436",
    "#cc0000",
    "#4e9a06",
    "#c4a000",
    "#3465a4",
    "#75507b",
    "#06989a",
    "#d3d7cf",
    "#555753",
    "#ef2929",
    "#8ae234",
    "#fce94f",
    "#729fcf",
    "#ad7fa8",
    "#34e2e2",
    "#eeeeec",
  ];
  const steps = [0, 95, 135, 175, 215, 255];
  const hex = (n: number) => n.toString(16).padStart(2, "0");
  for (let i = 0; i < 216; i++) {
    const r = steps[Math.floor(i / 36)] ?? 0;
    const g = steps[Math.floor(i / 6) % 6] ?? 0;
    const b = steps[i % 6] ?? 0;
    base.push(`#${hex(r)}${hex(g)}${hex(b)}`);
  }
  for (let i = 0; i < 24; i++) {
    const v = 8 + i * 10;
    base.push(`#${hex(v)}${hex(v)}${hex(v)}`);
  }
  return base;
})();

export interface ScreenLine {
  html: string;
  text: string;
  /** Last written by stderr. */
  err: boolean;
}

function newTerminal(cols: number, rows: number): Terminal {
  return new Terminal({
    cols,
    rows,
    scrollback: SCROLLBACK,
    allowProposedApi: true,
    // PTY output already carries \r\n; pipe output has bare \n.
    convertEol: true,
  });
}

function write(term: Terminal, data: string): Promise<void> {
  return new Promise((res) => term.write(data, res));
}

function absoluteRow(term: Terminal): number {
  return term.buffer.active.baseY + term.buffer.active.cursorY;
}

/**
 * Replays the chosen streams, merged by time, into a headless terminal and
 * returns its lines. Lines a stderr chunk wrote to are flagged.
 */
export async function replay(
  events: StepEvent[],
  streams: Stream[],
  cols: number,
  rows: number,
): Promise<ScreenLine[]> {
  const term = newTerminal(cols, rows);
  const errRows = new Set<number>();
  for (const e of events) {
    if (!streams.includes(e.s)) continue;
    const before = absoluteRow(term);
    await write(term, e.d);
    const after = absoluteRow(term);
    if (e.s === "err") {
      // A chunk ending in a newline leaves the cursor on the next, untouched row.
      const last = e.d.endsWith("\n") ? after - 1 : after;
      for (let r = before; r <= last; r++) errRows.add(r);
    } else if (e.s === "out") {
      for (let r = before; r <= after; r++) {
        if (r < after || !e.d.endsWith("\n")) errRows.delete(r);
      }
    }
  }
  const buffer = term.buffer.active;
  const lines: ScreenLine[] = [];
  const cell = buffer.getNullCell();
  for (let y = 0; y < buffer.length; y++) {
    const line = buffer.getLine(y);
    if (!line) continue;
    const continues = buffer.getLine(y + 1)?.isWrapped ?? false;
    const next = {
      html: lineHtml(line, cols, cell, continues),
      text: line.translateToString(!continues),
      err: errRows.has(y),
    };
    // A row the terminal wrapped continues the previous line; keep it whole
    // so text copies cleanly. The page wraps it again at the session width.
    const prev = lines.at(-1);
    if (line.isWrapped && prev) {
      prev.html += next.html;
      prev.text += next.text;
      prev.err ||= next.err;
    } else {
      lines.push(next);
    }
  }
  while (lines.length > 0 && lines.at(-1)?.text === "") lines.pop();
  term.dispose();
  return lines;
}

/** Plain text of the chosen streams as the terminal would show them. */
export async function plainText(
  events: StepEvent[],
  streams: Stream[],
  cols: number,
  rows: number,
): Promise<string> {
  const lines = await replay(events, streams, cols, rows);
  return lines.map((l) => l.text).join("\n");
}

function color(mode: "fg" | "bg", c: IBufferCell): string | undefined {
  const isDefault = mode === "fg" ? c.isFgDefault() : c.isBgDefault();
  if (isDefault) return undefined;
  const value = mode === "fg" ? c.getFgColor() : c.getBgColor();
  const rgb = mode === "fg" ? c.isFgRGB() : c.isBgRGB();
  if (rgb) return `#${value.toString(16).padStart(6, "0")}`;
  return PALETTE[value];
}

function styleOf(c: IBufferCell): string {
  let fg = color("fg", c);
  let bg = color("bg", c);
  if (c.isBold() && fg && !c.isFgRGB()) {
    // Bold brightens the first eight colors, as most terminals do.
    const i = c.getFgColor();
    if (i < 8) fg = PALETTE[i + 8];
  }
  if (c.isInverse())
    [fg, bg] = [bg ?? "var(--term-bg)", fg ?? "var(--term-fg)"];
  const css: string[] = [];
  if (fg) css.push(`color:${fg}`);
  if (bg) css.push(`background:${bg}`);
  if (c.isBold()) css.push("font-weight:bold");
  if (c.isDim()) css.push("opacity:.6");
  if (c.isItalic()) css.push("font-style:italic");
  const deco = [
    c.isUnderline() ? "underline" : "",
    c.isStrikethrough() ? "line-through" : "",
  ].filter(Boolean);
  if (deco.length > 0) css.push(`text-decoration:${deco.join(" ")}`);
  if (c.isInvisible()) css.push("visibility:hidden");
  return css.join(";");
}

export function escapeHtml(s: string): string {
  return s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function lineHtml(
  line: NonNullable<ReturnType<Terminal["buffer"]["active"]["getLine"]>>,
  cols: number,
  cell: IBufferCell,
  continues: boolean,
): string {
  // Cells past the text are kept only if they paint a background; a row the
  // next one continues is text to its full width.
  const width = line.translateToString(!continues).length;
  let html = "";
  let style = "";
  let run = "";
  const flush = () => {
    if (run === "") return;
    html += style
      ? `<span style="${style}">${escapeHtml(run)}</span>`
      : escapeHtml(run);
    run = "";
  };
  for (let x = 0; x < Math.min(cols, line.length); x++) {
    line.getCell(x, cell);
    if (cell.getWidth() === 0) continue;
    const s = styleOf(cell);
    if (x >= width && !s.includes("background")) break;
    if (s !== style) {
      flush();
      style = s;
    }
    run += cell.getChars() || " ";
  }
  flush();
  return html;
}
