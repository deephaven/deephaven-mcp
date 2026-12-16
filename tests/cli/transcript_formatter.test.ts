import { expect, test } from "bun:test";
import { resolve } from "node:path";

const script = resolve(
  import.meta.dir,
  "../../.agents/skills/dh-cli-testing/scripts/format-transcript.ts",
);

function format(input: unknown) {
  const result = Bun.spawnSync([process.execPath, script], {
    stdin: Buffer.from(JSON.stringify(input)),
    stdout: "pipe",
    stderr: "pipe",
  });
  return {
    stdout: result.stdout.toString(),
    stderr: result.stderr.toString(),
    exit: result.exitCode,
  };
}

test("formats a command and JSON without changing numeric spellings or keys", () => {
  const result = format({
    title: "List",
    outcome: "PASS",
    command: "bun run dev -- console",
    runnerCommand: "bun src/main.ts console",
    exit: 0,
    stdout: {
      format: "json",
      text: '{"n":9007199254740993,"n":1e+20,"a":[{},true]}',
    },
  });
  expect(result.exit).toBe(0);
  expect(result.stderr).toBe("");
  expect(result.stdout).toBe(
    '### ✅ PASS — List\n\n```sh\n$ bun run dev -- console\n$ bun src/main.ts console\n```\n\n> ```json\n> {\n>   "n": 9007199254740993,\n>   "n": 1e+20,\n>   "a": [\n>     {},\n>     true\n>   ]\n> }\n> ```\n',
  );
});

test("labels separate streams and a passing expected error", () => {
  const result = format({
    title: "Missing code",
    outcome: "PASS",
    command: "dh exec",
    runnerCommand: "bun src/main.ts exec",
    exit: 2,
    stdout: { format: "text", text: "partial output\n" },
    stderr: { format: "json", text: '{"error":"missing code"}' },
  });
  expect(result.exit).toBe(0);
  expect(result.stdout).toContain("✅ PASS — Missing code (exit 2)");
  expect(result.stdout).toContain(
    "```sh\n$ dh exec\n$ bun src/main.ts exec\n```",
  );
  expect(result.stdout).toContain(
    "> **stdout**\n>\n> ```text\n> partial output",
  );
  expect(result.stdout).toContain(
    '> ⚠️ **stderr**\n>\n> ```json\n> {\n>   "error": "missing code"\n> }',
  );
  expect(result.stdout).not.toContain("> $ bun");
});

test("formats a stderr-only case without an empty stdout block", () => {
  const result = format({
    title: "Missing code",
    outcome: "PASS",
    command: "dh exec",
    runnerCommand: "bun src/main.ts exec",
    exit: 2,
    stderr: { format: "json", text: '{"error":"missing code"}' },
  });
  expect(result.stdout).toBe(
    '### ✅ PASS — Missing code (exit 2)\n\n```sh\n$ dh exec\n$ bun src/main.ts exec\n```\n\n> ⚠️ **stderr**\n>\n> ```json\n> {\n>   "error": "missing code"\n> }\n> ```\n',
  );
});

test("handles empty streams, unknown exit, and embedded Markdown fences", () => {
  const result = format({
    title: "Interrupted",
    outcome: "BLOCKED",
    command: "dh exec",
    exit: null,
    stdout: { format: "text", text: "" },
    stderr: { format: "text", text: "unexpected ``` marker" },
  });
  expect(result.stdout).toContain(
    "⚠️ BLOCKED — Interrupted (exit status unknown)",
  );
  expect(result.stdout).not.toContain("stdout");
  expect(result.stdout).toContain(
    "> ````text\n> unexpected ``` marker\n> ````",
  );
});

test("keeps multiline commands and embedded fences inside the command block", () => {
  const result = format({
    title: "Multiline script",
    outcome: "PASS",
    command: "dh exec -c 'print(\"```\")\nprint(2)'",
    exit: 0,
  });
  expect(result.stdout).toContain(
    "````sh\n$ dh exec -c 'print(\"```\")\nprint(2)'\n````",
  );
});

test("rejects malformed or incomplete input without emitting a partial case", () => {
  for (const input of [
    { title: "Missing status", command: "dh", exit: 0 },
    {
      title: "Invalid JSON",
      outcome: "PASS",
      command: "dh",
      exit: 0,
      stdout: { format: "json", text: '{"value":' },
    },
  ]) {
    const result = format(input);
    expect(result.exit).toBe(1);
    expect(result.stdout).toBe("");
    expect(result.stderr).toStartWith("format-transcript:");
  }
});
