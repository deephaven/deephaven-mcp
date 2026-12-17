type Outcome = "PASS" | "FAIL" | "BLOCKED" | "SKIPPED";
type OutputFormat = "json" | "text";

interface Output {
  text: string;
  format: OutputFormat;
}

interface ExecutedCase {
  title: string;
  outcome: Exclude<Outcome, "SKIPPED">;
  command: string;
  runnerCommand?: string;
  exit: number | null;
  stdout?: Output;
  stderr?: Output;
}

type TranscriptCase = ExecutedCase | { title: string; outcome: "SKIPPED" };

function record(value: unknown, name: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`${name} must be an object`);
  }
  return value as Record<string, unknown>;
}

function nonemptyLine(value: unknown, name: string): string {
  if (typeof value !== "string" || !value.trim() || /[\r\n]/.test(value)) {
    throw new Error(`${name} must be a nonempty single-line string`);
  }
  return value;
}

function nonemptyCommand(value: unknown, name: string): string {
  if (typeof value !== "string" || !value.trim()) {
    throw new Error(`${name} must be a nonempty string`);
  }
  return value;
}

function output(value: unknown, name: string): Output | undefined {
  if (value === undefined) return undefined;
  const obj = record(value, name);
  if (typeof obj.text !== "string") {
    throw new Error(`${name}.text must be a string`);
  }
  if (obj.format !== "json" && obj.format !== "text") {
    throw new Error(`${name}.format must be json or text`);
  }
  return { text: obj.text, format: obj.format };
}

function parseCase(value: unknown): TranscriptCase {
  const obj = record(value, "input");
  if (
    obj.outcome !== "PASS" &&
    obj.outcome !== "FAIL" &&
    obj.outcome !== "BLOCKED" &&
    obj.outcome !== "SKIPPED"
  ) {
    throw new Error("outcome must be PASS, FAIL, BLOCKED, or SKIPPED");
  }
  const title = nonemptyLine(obj.title, "title");
  if (obj.outcome === "SKIPPED") {
    if (
      obj.command !== undefined ||
      obj.runnerCommand !== undefined ||
      obj.exit !== undefined ||
      obj.stdout !== undefined ||
      obj.stderr !== undefined
    ) {
      throw new Error("skipped cases cannot have commands, exits, or output");
    }
    return { title, outcome: "SKIPPED" };
  }
  if (
    obj.exit !== null &&
    (typeof obj.exit !== "number" || !Number.isInteger(obj.exit))
  ) {
    throw new Error("exit must be an integer or null for unknown");
  }
  return {
    title,
    outcome: obj.outcome,
    command: nonemptyCommand(obj.command, "command"),
    runnerCommand:
      obj.runnerCommand === undefined
        ? undefined
        : nonemptyCommand(obj.runnerCommand, "runnerCommand"),
    exit: obj.exit,
    stdout: output(obj.stdout, "stdout"),
    stderr: output(obj.stderr, "stderr"),
  };
}

// Formatting only whitespace preserves JSON number spellings, key order, and duplicates.
function prettyJson(text: string): string {
  try {
    JSON.parse(text);
  } catch {
    throw new Error("output marked json must contain valid JSON");
  }
  const tokens =
    text.match(
      /"(?:\\.|[^"\\])*"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false|null|[{}[\],:]/g,
    ) ?? [];
  let result = "";
  let depth = 0;
  for (const [index, token] of tokens.entries()) {
    const next = tokens[index + 1];
    const previous = tokens[index - 1];
    if (token === "{" || token === "[") {
      result += token;
      depth++;
      if (next !== "}" && next !== "]") result += `\n${"  ".repeat(depth)}`;
    } else if (token === "}" || token === "]") {
      depth--;
      if (previous !== "{" && previous !== "[") {
        result += `\n${"  ".repeat(depth)}`;
      }
      result += token;
    } else if (token === ",") {
      result += `,\n${"  ".repeat(depth)}`;
    } else if (token === ":") {
      result += ": ";
    } else {
      result += token;
    }
  }
  return result;
}

function fence(content: string, language: string): string {
  const runs = content.match(/`+/g) ?? [];
  const width = Math.max(3, ...runs.map((run) => run.length + 1));
  const marker = "`".repeat(width);
  return `${marker}${language}\n${content}${/[\r\n]$/.test(content) ? "" : "\n"}${marker}`;
}

function escapeTitle(title: string): string {
  return title.replace(/[\\`*_{}[\]()#+\-.!<>|~&]/g, "\\$&");
}

function formatOutput(value: Output): string {
  const text = value.format === "json" ? prettyJson(value.text) : value.text;
  return fence(text, value.format === "json" ? "json" : "text");
}

function formatCase(test: TranscriptCase): string {
  const symbols: Record<Outcome, string> = {
    PASS: "✅",
    FAIL: "❌",
    BLOCKED: "⚠️",
    SKIPPED: "⚠️",
  };
  const title = escapeTitle(test.title);
  if (test.outcome === "SKIPPED") {
    return `### ${symbols.SKIPPED} SKIPPED — ${title}\n`;
  }
  let exit = "";
  if (test.exit === null) exit = " (exit status unknown)";
  else if (test.exit !== 0) exit = ` (exit ${test.exit})`;
  const commands = [test.command, test.runnerCommand]
    .filter((command): command is string => command !== undefined)
    .map((command) => `$ ${command}`)
    .join("\n");
  const sections = [
    `### ${symbols[test.outcome]} ${test.outcome} — ${title}${exit}`,
    fence(commands, "sh"),
  ];
  const hasStdout = test.stdout !== undefined && test.stdout.text.length > 0;
  const hasStderr = test.stderr !== undefined && test.stderr.text.length > 0;
  const outputs: string[] = [];
  if (hasStdout && test.stdout) {
    const missingNewline =
      test.stdout.format === "text" && !test.stdout.text.endsWith("\n");
    if (missingNewline) outputs.push("**stdout** (no final newline)");
    else if (hasStderr) outputs.push("**stdout**");
    outputs.push(formatOutput(test.stdout));
  }
  if (hasStderr && test.stderr) {
    const missingNewline =
      test.stderr.format === "text" && !test.stderr.text.endsWith("\n");
    outputs.push(
      `⚠️ **stderr**${missingNewline ? " (no final newline)" : ""}`,
      formatOutput(test.stderr),
    );
  }
  if (outputs.length) {
    sections.push(
      outputs
        .join("\n\n")
        .split(/(\r\n|\r|\n)/)
        .map((part, index) => {
          if (index % 2 !== 0) return part;
          return part ? `> ${part}` : ">";
        })
        .join(""),
    );
  }
  return `${sections.join("\n\n")}\n`;
}

if (import.meta.main) {
  try {
    const raw = await Bun.stdin.text();
    let input: unknown;
    try {
      input = JSON.parse(raw);
    } catch {
      throw new Error("stdin must contain a JSON object");
    }
    process.stdout.write(formatCase(parseCase(input)));
  } catch (error) {
    console.error(
      `format-transcript: ${error instanceof Error ? error.message : "unexpected error"}`,
    );
    process.exitCode = 1;
  }
}
