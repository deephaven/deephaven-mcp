import { expect, spyOn, test } from "bun:test";
import { stripVTControlCharacters } from "node:util";
import { Command } from "commander";
import { shapeCollection } from "../../src/actions/collection/shaping.ts";
import * as discovery from "../../src/actions/pq/discovery.ts";
import * as collection from "../../src/cli/collection.ts";
import { GLOBAL_OPTIONS, registerCommand } from "../../src/cli/command.ts";
import { CommandLifecycle } from "../../src/cli/lifecycle.ts";
import { pq } from "../../src/commands/pq/index.ts";
import * as output from "../../src/output.ts";
import { CLI, run } from "../helpers.ts";

const env = {
  DH_CLI_AUTO_UPDATE: "off",
  DH_CLI_PROFILE: undefined,
  DH_CLI_SERVER: undefined,
};

test.each([
  { args: ["detail", "10", "--fields", "name,serial,status"] },
  { args: ["detail", "--fields", "name,serial,status", "10"] },
  { args: ["--fields", "name,serial,status", "detail", "10"] },
])(
  "PQ detail applies fields regardless of option position",
  async ({ args }) => {
    const detail = spyOn(discovery, "detailPq").mockResolvedValue({
      name: "test",
      serial: "10",
      status: "Running",
      scriptCode: "must not appear",
    });
    const printed = spyOn(output, "result").mockImplementation(() => {});
    const root = new Command("dh");
    for (const option of GLOBAL_OPTIONS) root.addOption(option);
    registerCommand(root.command("pq"), pq, new CommandLifecycle());
    try {
      await root.parseAsync(
        ["pq", ...args, "--profile", "test-profile", "-o", "json"],
        { from: "user" },
      );
      expect(detail.mock.calls[0]?.[1]).toBe("test-profile");
      expect(detail.mock.calls[0]?.[4]).toBe(false);
      expect(printed.mock.calls[0]?.[1]).toEqual({
        name: "test",
        serial: "10",
        status: "Running",
      });
      expect(printed.mock.calls[0]?.[0]()).toEqual([
        "name: test",
        "serial: 10",
        "status: Running",
      ]);
    } finally {
      detail.mockRestore();
      printed.mockRestore();
    }
  },
);

test("PQ detail without fields retains full detail", async () => {
  const designated = {
    status: "Running",
    workerHost: "worker-1",
    objects: [{ name: "Prices", type: "Table" }],
  };
  const detail = spyOn(discovery, "detailPq").mockResolvedValue({
    name: "test",
    serial: "10",
    scriptCode: "x = 1\nprint(x)",
    designated,
    replicas: [designated],
    typeSpecificFields: {
      TerminationDelay: { type: "long", value: "600000" },
    },
  });
  const printed = spyOn(output, "result").mockImplementation(() => {});
  const warning = spyOn(output, "err").mockImplementation(() => {});
  const root = new Command("dh");
  for (const option of GLOBAL_OPTIONS) root.addOption(option);
  registerCommand(root.command("pq"), pq, new CommandLifecycle());
  try {
    await root.parseAsync(["pq", "detail", "10"], { from: "user" });
    expect(detail.mock.calls[0]?.[4]).toBe(true);
    expect(printed.mock.calls[0]?.[1]).toMatchObject({
      name: "test",
      serial: "10",
      scriptCode: "x = 1\nprint(x)",
      designated,
      replicas: [designated],
      typeSpecificFields: {
        TerminationDelay: { type: "long", value: "600000" },
      },
    });
    const human = printed.mock.calls[0]?.[0]();
    expect(human).toContain("scriptCode:");
    expect(human).toContain("  print(x)");
    expect(human).toContain("  - status: Running");
    expect(human).toContain("  status: Running");
    expect(human).toContain("  workerHost: worker-1");
    expect(human).toContain("  TerminationDelay:");
  } finally {
    detail.mockRestore();
    printed.mockRestore();
    warning.mockRestore();
  }
});

test("PQ detail displays selectable nested keys at their own level", async () => {
  const detail = spyOn(discovery, "detailPq").mockResolvedValue({
    name: "test",
    serial: "10",
    designated: { status: "Running", workerHost: "worker-1" },
  });
  const printed = spyOn(output, "result").mockImplementation(() => {});
  const root = new Command("dh");
  for (const option of GLOBAL_OPTIONS) root.addOption(option);
  registerCommand(root.command("pq"), pq, new CommandLifecycle());
  try {
    await root.parseAsync(
      ["pq", "detail", "10", "--fields", "designated.status"],
      { from: "user" },
    );
    expect(printed.mock.calls[0]?.[0]()).toEqual([
      "designated:",
      "  status: Running",
      "serial: 10",
      "name: test",
    ]);
    expect(printed.mock.calls[0]?.[1]).toEqual({
      designated: { status: "Running" },
      serial: "10",
      name: "test",
    });
  } finally {
    detail.mockRestore();
    printed.mockRestore();
  }
});

test("PQ commands and collection options are discoverable from the CLI", async () => {
  const root = await run([...CLI, "--help"], env);
  expect(root.code).toBe(0);
  expect(root.stdout).toContain(
    "List and select Enterprise persistent queries.",
  );
  expect(root.stdout).not.toContain("PQ field reference");
  const result = await run([...CLI, "pq", "--help"], env);
  expect(result.code).toBe(0);
  expect(result.stdout).toContain("--filter");
  expect(result.stdout).toContain("--viewport");
  expect(result.stdout).toContain("--truncate <n>");
  expect(result.stdout.replace(/\s+/g, " ")).toContain(
    "default: status,serial,name,owner",
  );
  expect(result.stdout.replace(/\s+/g, " ")).toContain("PQ field reference");
  expect(result.stdout.replace(/\s+/g, " ")).toContain(
    "cannot be combined with --fields",
  );
  expect(result.stdout).toContain("detail");
  expect(result.stdout).toContain("use");
  const detail = await run([...CLI, "pq", "detail", "--help"], env);
  expect(detail.code).toBe(0);
  expect(detail.stdout.replace(/\s+/g, " ")).toContain(
    "default: all; serial and name are always included",
  );
  expect(detail.stdout.match(/--fields <paths>/g)).toHaveLength(1);
  expect(detail.stdout).not.toContain("--field-preview");
  expect(detail.stdout).toContain("--profile <name>");
});

test("PQ CSV supports configurable truncation without changing JSON", async () => {
  const name = "long-name-".repeat(6);
  const shaped = shapeCollection([{ name }], [{ path: "name" }], ["name"], {});
  const list = spyOn(discovery, "listPqs").mockResolvedValue({
    shaped,
    selectedIndex: null,
  });
  const printed = spyOn(output, "result").mockImplementation(() => {});
  const render = spyOn(collection, "collectionCsv");
  try {
    for (const args of [
      [],
      ["--truncate", "10"],
      ["--truncate", "0"],
      ["--truncate", "50"],
      ["-o", "json"],
      ["--truncate", "10", "-o", "json"],
    ]) {
      const root = new Command("dh");
      for (const option of GLOBAL_OPTIONS) root.addOption(option);
      registerCommand(root.command("pq"), pq, new CommandLifecycle());
      await root.parseAsync(["pq", ...args], { from: "user" });
    }
    expect(render).not.toHaveBeenCalled();
    const defaultHuman = printed.mock.calls[0]?.[0]();
    expect(defaultHuman).toContain(`${name.slice(0, 39)}…`);
    expect(defaultHuman).toContain(
      "Some cells truncated; use --truncate 0 or -o json for full values.",
    );
    const limited = printed.mock.calls[1]?.[0]();
    expect(limited).toContain(`${name.slice(0, 9)}…`);
    const full = printed.mock.calls[2]?.[0]();
    expect(full).toEqual(["name", name, "", "Returned 1 of 1 PQs."]);
    const longer = printed.mock.calls[3]?.[0]();
    expect(longer).toContain(`${name.slice(0, 49)}…`);
    expect(render).toHaveBeenCalledTimes(4);
    for (const call of printed.mock.calls)
      expect(call[1]).toMatchObject({ items: [{ name }] });
  } finally {
    list.mockRestore();
    printed.mockRestore();
    render.mockRestore();
  }
});

test("PQ CSV colors only when opted in on a terminal", async () => {
  const script = `
    import { spyOn } from "bun:test";
    import { Command } from "commander";
    import { shapeCollection } from ${JSON.stringify(new URL("../../src/actions/collection/shaping.ts", import.meta.url).href)};
    import * as discovery from ${JSON.stringify(new URL("../../src/actions/pq/discovery.ts", import.meta.url).href)};
    import { GLOBAL_OPTIONS, registerCommand } from ${JSON.stringify(new URL("../../src/cli/command.ts", import.meta.url).href)};
    import { CommandLifecycle } from ${JSON.stringify(new URL("../../src/cli/lifecycle.ts", import.meta.url).href)};
    import { pq } from ${JSON.stringify(new URL("../../src/commands/pq/index.ts", import.meta.url).href)};
    Object.defineProperty(process.stdout, "isTTY", { value: process.argv[1] === "tty" });
    const shaped = shapeCollection(
      [{ name: "first\\nline", owner: "\`code\`", c: "three", d: "four", e: "five", f: "six" },
       { name: 'comma,"quote"', owner: "other", c: "3", d: "4", e: "5", f: "6" }],
      ["name", "owner", "c", "d", "e", "f"].map((path) => ({ path })),
      ["name", "owner", "c", "d", "e", "f"], {},
    );
    spyOn(discovery, "listPqs").mockResolvedValue({ shaped, selectedIndex: 1 });
    const root = new Command("dh");
    for (const option of GLOBAL_OPTIONS) root.addOption(option);
    registerCommand(root.command("pq"), pq, new CommandLifecycle());
    await root.parseAsync(["pq", "-o", process.argv[2]], { from: "user" });
  `;
  const expected = [
    "name,owner,c,d,e,f",
    "first\\nline,`code`,three,four,five,six",
    '"comma,""quote""",other,3,4,5,6',
    "",
    "Returned 2 of 2 PQs.",
    "Selected row: 2 (1-based, excluding header).",
    "",
  ].join("\n");
  for (const { tty, noColor, forceColor, colored } of [
    { tty: "tty", noColor: undefined, forceColor: undefined, colored: false },
    { tty: "tty", noColor: "", forceColor: undefined, colored: false },
    { tty: "tty", noColor: undefined, forceColor: "1", colored: true },
    { tty: "tty", noColor: "", forceColor: "1", colored: true },
    { tty: "tty", noColor: undefined, forceColor: "0", colored: false },
    { tty: "tty", noColor: undefined, forceColor: "false", colored: false },
    { tty: "tty", noColor: undefined, forceColor: "", colored: true },
    { tty: "tty", noColor: "1", forceColor: "1", colored: false },
    { tty: "pipe", noColor: undefined, forceColor: "1", colored: false },
  ]) {
    const result = await run([process.execPath, "-e", script, tty, "human"], {
      NO_COLOR: noColor,
      FORCE_COLOR: forceColor,
      TERM: "xterm",
    });
    expect(result.code).toBe(0);
    expect(result.stderr).toBe("");
    expect(stripVTControlCharacters(result.stdout)).toBe(expected);
    expect(result.stdout.includes("\x1b[")).toBe(colored);
    if (colored) {
      const header = result.stdout.split("\n")[0] ?? "";
      const colors = header
        .split(",")
        .map((cell) => cell.slice(0, cell.indexOf("m") + 1));
      expect(colors).toEqual([
        "\x1b[38;2;253;151;31m",
        "\x1b[38;2;102;217;239m",
        "\x1b[38;2;190;132;255m",
        "\x1b[38;2;249;38;114m",
        "\x1b[38;2;230;219;116m",
        "\x1b[38;2;253;151;31m",
      ]);
    }
  }
  const json = await run([process.execPath, "-e", script, "tty", "json"], {
    NO_COLOR: undefined,
    FORCE_COLOR: undefined,
  });
  expect(json.code).toBe(0);
  expect(json.stdout).not.toContain("\x1b[");
  expect(JSON.parse(json.stdout).items).toEqual([
    {
      name: "first\nline",
      owner: "`code`",
      c: "three",
      d: "four",
      e: "five",
      f: "six",
    },
    { name: 'comma,"quote"', owner: "other", c: "3", d: "4", e: "5", f: "6" },
  ]);
  const silent = await run([process.execPath, "-e", script, "tty", "silent"], {
    NO_COLOR: undefined,
    FORCE_COLOR: undefined,
  });
  expect(silent.code).toBe(0);
  expect(silent.stdout).toBe("");
});

test.each([
  { args: ["--head", "1", "--head", "2"] },
  { args: ["--head", "1", "--tail", "2"] },
  { args: ["--fields", "name", "--field-preview", "all"] },
  { args: ["--truncate", "-1"] },
  { args: ["--truncate", "1.5"] },
  { args: ["--truncate", "9007199254740992"] },
  { args: ["--truncate", "1", "--truncate", "2"] },
  { args: ["--viewport", "1:2:3"] },
  { args: ["--sort", "unknown"] },
])(
  "PQ rejects invalid collection options before authentication: %s",
  async ({ args }) => {
    const result = await run([...CLI, "pq", ...args, "-o", "json"], env);
    expect(result.code).toBe(2);
    expect(JSON.parse(result.stderr).code).toBe("usage");
  },
);

test("PQ reports conflicting selection options in human and JSON errors", async () => {
  const args = ["pq", "--head", "0", "--viewport", "0:2"];
  const human = await run([...CLI, ...args], env);
  expect(human.code).toBe(2);
  expect(human.stderr).toContain(
    "Item selection options cannot be combined: --head, --viewport",
  );
  const json = await run([...CLI, ...args, "-o", "json"], env);
  expect(json.code).toBe(2);
  expect(JSON.parse(json.stderr)).toMatchObject({
    code: "usage",
    error: "Item selection options cannot be combined: --head, --viewport",
  });
});

test("PQ reports conflicting field selection options in human and JSON errors", async () => {
  const args = ["pq", "--fields", "name", "--field-preview", "2"];
  const message =
    "Field selection options cannot be combined: --fields, --field-preview";
  const human = await run([...CLI, ...args], env);
  expect(human.code).toBe(2);
  expect(human.stderr).toContain(message);
  const json = await run([...CLI, ...args, "-o", "json"], env);
  expect(json.code).toBe(2);
  expect(JSON.parse(json.stderr)).toMatchObject({
    code: "usage",
    error: message,
  });
});

test("PQ warns about unmatched fields with an empty preview", async () => {
  const shaped = shapeCollection(
    Array.from({ length: 37 }, (_, index) => ({ name: `pq${index}` })),
    [{ path: "name" }],
    ["name"],
    { fields: "name,notAField", head: "0" },
  );
  const list = spyOn(discovery, "listPqs").mockResolvedValue({
    shaped,
    selectedIndex: null,
  });
  const printed = spyOn(output, "result").mockImplementation(() => {});
  const warning = spyOn(output, "err").mockImplementation(() => {});
  const root = new Command("dh");
  for (const option of GLOBAL_OPTIONS) root.addOption(option);
  registerCommand(root.command("pq"), pq, new CommandLifecycle());
  try {
    await root.parseAsync(["pq", "--head", "0", "--fields", "name,notAField"], {
      from: "user",
    });
    expect(warning).toHaveBeenCalledWith(
      "Warning: unmatched fields: notAField",
    );
    const human = printed.mock.calls[0]?.[0]();
    expect(human).toEqual([
      "name",
      "",
      "Returned 0 of 37 PQs.",
      "Item ranges: none.",
    ]);
    expect(printed.mock.calls[0]?.[1]).toMatchObject({
      items: [],
      omitted_items: 37,
      unmatched_fields: ["notAField"],
    });
  } finally {
    list.mockRestore();
    printed.mockRestore();
    warning.mockRestore();
  }
});

test("PQ detail rejects repeated fields before authentication", async () => {
  const result = await run(
    [
      ...CLI,
      "pq",
      "detail",
      "10",
      "--fields",
      "name",
      "--fields",
      "serial",
      "-o",
      "json",
    ],
    env,
  );
  expect(result.code).toBe(2);
  expect(JSON.parse(result.stderr).code).toBe("usage");
});
