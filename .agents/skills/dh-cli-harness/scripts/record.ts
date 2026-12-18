import { closeSync, createReadStream, writeSync } from "node:fs";
import { stripVTControlCharacters } from "node:util";
import { openpty } from "./pty.ts";
import {
  type Mode,
  type StepEvent,
  type Stream,
  secretRanges,
} from "./session.ts";

export type Action =
  | { kind: "wait-for"; pattern: RegExp }
  | { kind: "send"; text: string }
  | { kind: "paste"; text: string }
  | { kind: "sleep"; ms: number }
  | { kind: "signal"; name: NodeJS.Signals };

export interface RecordOptions {
  argv: string[];
  env: Record<string, string>;
  cwd: string;
  mode: Mode;
  cols: number;
  rows: number;
  /** Pipe mode only: bytes for stdin; without it stdin is /dev/null. */
  stdin?: string;
  actions: Action[];
  timeoutMs: number;
}

export interface Recording {
  startedAt: string;
  events: StepEvent[];
  exit: number | null;
  signal: string | null;
  timedOut: boolean;
  durationMs: number;
  /** Set when an action failed, e.g. a `--wait-for` that never matched. */
  actionError?: string;
}

/** How long to keep reading output after the child exits. */
const DRAIN_MS = 1000;
const KILL_GRACE_MS = 2000;
/** Pause after each key `--send` types. */
const KEY_GAP_MS = 20;
/** Output must be quiet this long after a `--wait-for` match. */
const SETTLE_MS = 150;

/** Runs `argv` and records every chunk of input and output with its timing. */
export async function record(opts: RecordOptions): Promise<Recording> {
  const events: StepEvent[] = [];
  const startedAt = new Date().toISOString();
  const t0 = performance.now();
  const now = () => Math.round((performance.now() - t0) * 10) / 10;
  const decoders = { out: new TextDecoder(), err: new TextDecoder() };
  const listeners = new Set<() => void>();
  const push = (s: Stream, d: string) => {
    if (d.length === 0) return;
    events.push({ t: now(), s, d });
    for (const l of listeners) l();
  };
  const onData = (s: "out" | "err") => (chunk: Uint8Array) =>
    push(s, decoders[s].decode(chunk, { stream: true }));

  let proc: Bun.Subprocess;
  let readers: Promise<void>[];
  let writeInput: (text: string) => void;
  let closeAll: () => void;

  if (opts.mode === "tty") {
    const out = openpty(opts.cols, opts.rows);
    const err = openpty(opts.cols, opts.rows);
    proc = Bun.spawn(opts.argv, {
      cwd: opts.cwd,
      env: opts.env,
      stdio: [out.slave, out.slave, err.slave],
    });
    closeSync(out.slave);
    closeSync(err.slave);
    const streams = [
      createReadStream("", { fd: out.master, autoClose: false }),
      createReadStream("", { fd: err.master, autoClose: false }),
    ] as const;
    streams[0].on("data", onData("out"));
    streams[1].on("data", onData("err"));
    // Linux reports EIO on the master once every slave fd is closed: that is EOF.
    readers = streams.map(
      (s) =>
        new Promise<void>((res) => {
          s.on("error", () => res());
          s.on("close", () => res());
          s.on("end", () => res());
        }),
    );
    writeInput = (text) => {
      writeSync(out.master, text);
    };
    closeAll = () => {
      for (const s of streams) s.destroy();
      for (const fd of [out.master, err.master]) {
        try {
          closeSync(fd);
        } catch {}
      }
    };
  } else {
    const p = Bun.spawn(opts.argv, {
      cwd: opts.cwd,
      env: opts.env,
      stdin:
        opts.stdin === undefined
          ? "ignore"
          : new TextEncoder().encode(opts.stdin),
      stdout: "pipe",
      stderr: "pipe",
    });
    proc = p;
    const pump = async (
      s: "out" | "err",
      stream: ReadableStream<Uint8Array>,
    ) => {
      for await (const chunk of stream) onData(s)(chunk);
    };
    readers = [pump("out", p.stdout), pump("err", p.stderr)];
    writeInput = () => {
      throw new Error("--send needs a terminal; use --stdin with --pipe.");
    };
    closeAll = () => {};
  }

  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    proc.kill("SIGTERM");
    setTimeout(() => proc.kill("SIGKILL"), KILL_GRACE_MS).unref();
  }, opts.timeoutMs);

  let actionError: string | undefined;
  const actionsDone = runActions(opts.actions, {
    events,
    listeners,
    exited: proc.exited,
    send: (text) => {
      writeInput(text);
      push("in", text);
    },
    signal: (name) => {
      proc.kill(name);
      push("sig", name);
    },
  }).catch((e: unknown) => {
    actionError = e instanceof Error ? e.message : String(e);
  });

  const exit = await proc.exited;
  clearTimeout(timer);
  const durationMs = now();
  await actionsDone;
  await Promise.race([Promise.all(readers), Bun.sleep(DRAIN_MS)]);
  closeAll();
  return {
    startedAt,
    events,
    exit: proc.signalCode ? null : exit,
    signal: proc.signalCode ?? null,
    timedOut,
    durationMs,
    actionError,
  };
}

interface ActionContext {
  events: StepEvent[];
  listeners: Set<() => void>;
  exited: Promise<number>;
  send: (text: string) => void;
  signal: (name: NodeJS.Signals) => void;
}

async function runActions(actions: Action[], ctx: ActionContext) {
  // Matching starts after the previous match, over stdout and stderr as shown.
  let searched = 0;
  let exited = false;
  ctx.exited.then(() => {
    exited = true;
  });
  for (const action of actions) {
    if (exited) {
      throw new Error(`process exited before ${describe(action)}.`);
    }
    switch (action.kind) {
      case "wait-for":
        searched = await waitFor(action.pattern, searched, ctx, () => exited);
        await settle(ctx, () => exited);
        break;
      case "send":
        // One write per key, as typing produces. Written together, keys read
        // as one chunk, and prompts drop or misparse them.
        for (const key of keys(action.text)) {
          ctx.send(key);
          await Bun.sleep(KEY_GAP_MS);
        }
        break;
      case "paste":
        ctx.send(action.text);
        break;
      case "sleep":
        await Bun.sleep(action.ms);
        break;
      case "signal":
        ctx.signal(action.name);
        break;
    }
  }
}

const ESC = String.fromCharCode(0x1b);
const KEY = new RegExp(`${ESC}(?:\\[[0-9;?]*[@-~]|O.|.)?|[\\s\\S]`, "gu");

/** `text` split into keys; an escape sequence (`\e[B`, `\eOP`, `\e[1;5C`) is one key. */
export function keys(text: string): string[] {
  return text.match(KEY) ?? [];
}

function describe(action: Action): string {
  switch (action.kind) {
    case "wait-for":
      return `--wait-for ${action.pattern}`;
    case "send":
      return `--send ${JSON.stringify(action.text)}`;
    case "paste":
      return `--paste ${JSON.stringify(action.text)}`;
    case "sleep":
      return `--sleep ${action.ms}`;
    case "signal":
      return `--signal ${action.name}`;
  }
}

/**
 * Waits for output to go quiet. A prompt is drawn before the program switches
 * the terminal to raw mode; input sent in between is echoed by the terminal
 * driver, which a person typing at human speed would never see.
 */
async function settle(ctx: ActionContext, hasExited: () => boolean) {
  let last = performance.now();
  const touch = () => {
    last = performance.now();
  };
  ctx.listeners.add(touch);
  while (!hasExited() && performance.now() - last < SETTLE_MS) {
    await Bun.sleep(SETTLE_MS / 5);
  }
  ctx.listeners.delete(touch);
}

function shown(events: StepEvent[]): string {
  return stripVTControlCharacters(
    events
      .filter((e) => e.s === "out" || e.s === "err")
      .map((e) => e.d)
      .join(""),
  );
}

function waitFor(
  pattern: RegExp,
  from: number,
  ctx: ActionContext,
  hasExited: () => boolean,
): Promise<number> {
  return new Promise((res, rej) => {
    const check = () => {
      const text = shown(ctx.events);
      const m = pattern.exec(text.slice(from));
      if (m) {
        ctx.listeners.delete(check);
        res(from + m.index + m[0].length);
      } else if (hasExited()) {
        ctx.listeners.delete(check);
        rej(new Error(`--wait-for ${pattern} never matched before exit.`));
      }
    };
    ctx.listeners.add(check);
    ctx.exited.then(() => setTimeout(check, DRAIN_MS / 2));
    check();
  });
}

/**
 * Redacts each stream across chunk boundaries: matches are found in the
 * stream's whole text and cut out of every chunk they span; the chunk where a
 * match starts gets the replacement.
 */
export function redactEvents(events: StepEvent[], secrets: string[]): void {
  for (const s of ["out", "err", "in"] as const) {
    const chunks = events.filter((e) => e.s === s);
    const ranges = secretRanges(chunks.map((e) => e.d).join(""), secrets);
    if (ranges.length === 0) continue;
    let start = 0;
    for (const e of chunks) {
      const end = start + e.d.length;
      let text = "";
      let pos = start;
      for (const r of ranges) {
        if (r.end <= start || r.start >= end) continue;
        text += e.d.slice(pos - start, Math.max(r.start, start) - start);
        if (r.start >= start) text += r.replacement;
        pos = Math.min(r.end, end);
      }
      text += e.d.slice(pos - start);
      e.d = text;
      start = end;
    }
  }
}
