import { expect, spyOn, test } from "bun:test";
import { Command } from "commander";
import { shapeCollection } from "../../src/actions/collection/shaping.ts";
import * as discovery from "../../src/actions/pq/discovery.ts";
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
  const result = await run([...CLI, "pq", "--help"], env);
  expect(result.code).toBe(0);
  expect(result.stdout).toContain("--filter");
  expect(result.stdout).toContain("--viewport");
  expect(result.stdout.replace(/\s+/g, " ")).toContain(
    "default: status,serial,name,owner",
  );
  expect(result.stdout).toContain("default limit 20");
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

test.each([
  { args: ["--head", "1", "--head", "2"] },
  { args: ["--head", "1", "--tail", "2"] },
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

test("PQ warns about unmatched fields while aligning an empty preview", async () => {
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
      "  | name                    |",
      "  | ... 37 rows omitted ... |",
      "Returned 0 of 37 PQs.",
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
