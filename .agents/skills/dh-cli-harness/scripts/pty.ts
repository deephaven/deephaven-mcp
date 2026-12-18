import { dlopen, FFIType, ptr } from "bun:ffi";

export interface Pty {
  /** Our end: read the child's output from it, write the child's input to it. */
  master: number;
  /** The child's end: pass it to `Bun.spawn` as a stdio fd, then close it here. */
  slave: number;
}

const LIBRARIES: Partial<Record<NodeJS.Platform, string[]>> = {
  linux: ["libc.so.6"],
  darwin: ["libSystem.B.dylib", "libutil.dylib"],
};

const SYMBOLS = {
  openpty: {
    args: [FFIType.ptr, FFIType.ptr, FFIType.ptr, FFIType.ptr, FFIType.ptr],
    returns: FFIType.i32,
  },
} as const;

let openptyFn: ((...args: unknown[]) => number) | undefined;

function load(): (...args: unknown[]) => number {
  if (openptyFn) return openptyFn;
  const names = LIBRARIES[process.platform];
  if (!names) {
    throw new Error(`No PTY support on ${process.platform}; use --pipe.`);
  }
  for (const name of names) {
    try {
      const lib = dlopen(name, SYMBOLS);
      openptyFn = lib.symbols.openpty as (...args: unknown[]) => number;
      return openptyFn;
    } catch {}
  }
  throw new Error(`openpty not found in ${names.join(", ")}; use --pipe.`);
}

/** Opens a pseudo-terminal of the given size (libc `openpty`). */
export function openpty(cols: number, rows: number): Pty {
  const master = new Int32Array(1);
  const slave = new Int32Array(1);
  // struct winsize { ws_row, ws_col, ws_xpixel, ws_ypixel }
  const size = new Uint16Array([rows, cols, 0, 0]);
  if (load()(ptr(master), ptr(slave), null, null, ptr(size)) !== 0) {
    throw new Error("openpty failed");
  }
  return { master: master[0] ?? -1, slave: slave[0] ?? -1 };
}
