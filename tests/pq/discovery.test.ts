import { expect, spyOn, test } from "bun:test";
import type { QueryInfo } from "@deephaven-enterprise/jsapi-types";
import { Command } from "commander";
import * as auth from "../../src/actions/auth/session.ts";
import type { Session } from "../../src/actions/auth/signin.ts";
import { Store } from "../../src/actions/auth/store.ts";
import {
  detailPq,
  discoverPqs,
  listPqs,
  resolveQuery,
  selectPq,
  waitForQueryInfo,
} from "../../src/actions/pq/discovery.ts";
import { PQ_FIELDS } from "../../src/actions/pq/fields.ts";
import * as queryTable from "../../src/actions/pq/query-table.ts";
import type { Context } from "../../src/cli/command.ts";
import { CommandLifecycle } from "../../src/cli/lifecycle.ts";
import { pq } from "../../src/commands/pq/index.ts";
import { DhError } from "../../src/errors.ts";
import { lazyPrompter } from "../../src/ui/prompt.ts";
import { tempDir } from "../helpers.ts";

function query(serial: string, name: string, type = "Script"): QueryInfo {
  const properties = {
    serial,
    name,
    type,
    enabled: true,
    displayable: true,
    owner: "alice",
    dbServerName: "server",
    workerKind: "python",
    scriptLanguage: "Python",
    scriptPath: null,
    heapSize: 4,
    additionalMemory: 0,
    dataMemoryRatio: 0.1,
    jvmProfile: "default",
    jvmArguments: [],
    classpathAdditions: [],
    envVarEntries: [],
    enableGcLogs: false,
    timeout: 1000,
    genericWorkerControl: null,
    kubernetesControl: null,
    pythonControl: null,
    typeSpecificFields: null,
    scheduling: [],
    schedulingStartTime: null,
    schedulingEndTime: null,
    schedulingTimeZone: null,
    schedulingDetails: null,
    replicaCount: 1,
    spareCount: 0,
    assignmentPolicy: null,
    assignmentPolicyParams: null,
    replicas: [],
    spares: [],
    adminGroups: [],
    viewerGroups: [],
    restartUsers: 1,
  } satisfies Partial<QueryInfo>;
  // JS API methods and deprecated fields are not used by discovery.
  return properties as unknown as QueryInfo;
}

function session(queries: QueryInfo[], profileName = "one"): Session {
  return {
    origin: "https://example.test",
    kind: "enterprise",
    cacheRoot: "/tmp",
    user: "alice",
    profileName,
    enterprise: {
      client: {
        getKnownConfigs: () => queries,
        getEditableQuery: async () => ({ scriptCode: "print(1)" }),
      },
    },
  } as unknown as Session;
}

function mockQueryTable(queries: QueryInfo[]) {
  const snapshots: number[][] = [];
  type Row = Record<string, unknown>;
  type Condition = {
    test: (row: Row) => boolean;
    and: (other: Condition) => Condition;
    or: (other: Condition) => Condition;
  };
  const condition = (test: Condition["test"]): Condition => ({
    test,
    and: (other) => condition((row) => test(row) && other.test(row)),
    or: (other) => condition((row) => test(row) || other.test(row)),
  });
  const column = (name: string) => ({
    name,
    sort: () => ({
      asc: () => ({ name, descending: false }),
      desc: () => ({ name, descending: true }),
    }),
    filter: () => ({
      isNull: () => condition((row) => row[name] == null),
      notIn: (values: unknown[]) =>
        condition((row) => !values.includes(row[name])),
      eq: (value: unknown) => condition((row) => row[name] === value),
    }),
  });
  const source: Row[] = queries.map((query) => ({
    Parent: null,
    Serial: query.serial,
    Name: query.name,
    Owner: query.owner,
    DbServerName: query.dbServerName,
    Enabled: query.enabled,
    Language: query.scriptLanguage,
    HeapSize: query.heapSize,
  }));
  let selected = source;
  let predicates: Condition[] = [];
  let sorting: { name: string; descending: boolean }[] = [];
  const table = {
    get size() {
      return selected.length;
    },
    addEventListener: () => () => {},
    findColumn: column,
    applyFilter: (filters: Condition[]) => {
      predicates = filters;
    },
    applySort: (sorts: { name: string; descending: boolean }[]) => {
      sorting = sorts;
    },
    batch: async (run: () => void) => {
      run();
      selected = source.filter((row) =>
        predicates.every((filter) => filter.test(row)),
      );
      selected.sort((left, right) => {
        for (const sort of sorting) {
          const a = left[sort.name];
          const b = right[sort.name];
          if (a === b) continue;
          let order: number;
          if (a == null) order = -1;
          else if (b == null) order = 1;
          else order = a < b ? -1 : 1;
          return sort.descending ? -order : order;
        }
        return 0;
      });
    },
    freeze: async () => ({
      size: selected.length,
      findColumn: column,
      createSnapshot: async ({ rows }: { rows: number[] }) => {
        snapshots.push(rows);
        return {
          rows: rows.map((index) => ({
            get: ({ name }: { name: string }) => selected[index]?.[name],
          })),
        };
      },
      close() {},
    }),
  };
  return {
    table,
    snapshots,
    api: {
      FilterValue: { ofString: (value: string) => value },
      RangeSet: {
        ofRange: (first: number, last: number) =>
          Array.from({ length: last - first + 1 }, (_, index) => first + index),
        ofRanges: (values: number[][]) => values.flat(),
      },
    },
  } as unknown as Awaited<ReturnType<typeof queryTable.openQueryTable>> & {
    snapshots: number[][];
  };
}

async function setup() {
  const store = new Store(await tempDir("dh-pq-"));
  await store.update((state) => {
    for (const [id, name] of [
      ["id1", "one"],
      ["id2", "two"],
    ]) {
      if (!id || !name) continue;
      state.config.profiles[id] = {
        name,
        server: "https://example.test",
        user: "alice",
        method: "password",
        createdAt: "",
      };
    }
  });
  return store;
}

test("resolve exact names, serials, numeric names and ambiguous names", () => {
  const queries = [
    query("10", "123"),
    query("11", "name:123"),
    query("12", "same"),
    query("13", "same"),
  ];
  expect(resolveQuery(queries, "00010").name).toBe("123");
  expect(resolveQuery(queries, "name:123").serial).toBe("10");
  expect(resolveQuery(queries, "name:name:123").serial).toBe("11");
  expect(() => resolveQuery(queries, "same")).toThrow("ambiguous");
  expect(() => resolveQuery(queries, "9223372036854775808")).toThrow("64-bit");
  expect(() => resolveQuery(queries, "999")).toThrow("not found");
});

test("discovery, per-profile selection, projection and stale selection", async () => {
  const queries = [
    query("10", "first"),
    query("11", "second"),
    query("12", "console", "InteractiveConsole"),
  ];
  const store = await setup();
  const lifecycle = new CommandLifecycle();
  const authSpy = spyOn(auth, "requireAuth").mockImplementation(
    async (profile) => session(queries, profile ?? "one"),
  );
  const tableSpy = spyOn(queryTable, "openQueryTable").mockImplementation(
    async () => mockQueryTable(queries),
  );
  try {
    await selectPq(store, "one", "first", lifecycle);
    await selectPq(store, "two", "second", lifecycle);
    expect((await discoverPqs(store, "one", lifecycle)).selection).toBe("10");
    expect((await discoverPqs(store, "two", lifecycle)).selection).toBe("11");
    expect((await discoverPqs(store, "one", lifecycle)).queries).toHaveLength(
      2,
    );
    expect(await detailPq(store, "one", undefined, lifecycle)).toMatchObject({
      name: "first",
      serial: "10",
      scriptCode: "print(1)",
      status: "Unknown",
    });
    const ctx: Context = {
      store,
      lifecycle,
      signal: lifecycle.signal,
      json: true,
      profileFlag: "one",
      noPrompt: true,
      ui: lazyPrompter(false),
      cli: new Command("dh"),
    };
    const list = await pq.run(ctx, [], {
      sort: "name",
      tail: "1",
      fields: "name,serial",
    });
    expect(list.json).toMatchObject({
      items: [{ name: "second", serial: "11" }],
      selected_index: null,
      total_items: 2,
      omitted_items: 1,
    });
    const all = await pq.run(ctx, [], { sort: "name" });
    expect(all.json).toMatchObject({ selected_index: 0 });
    const filtered = await pq.run(ctx, [], { filter: 'name = "second"' });
    expect(filtered.json).toMatchObject({
      selected_index: null,
      total_items: 1,
    });
    queries.shift();
    await expect(
      detailPq(store, "one", undefined, lifecycle),
    ).rejects.toMatchObject({
      code: "pq_not_found",
      hint: expect.stringContaining("pq use"),
    });
  } finally {
    authSpy.mockRestore();
    tableSpy.mockRestore();
  }
});

test("detail maps permission failures and explicit fields need not fetch editable configuration", async () => {
  const store = await setup();
  const current = session([query("10", "first")]);
  if (!current.enterprise) throw new Error("Missing test client");
  const editable = spyOn(
    current.enterprise.client,
    "getEditableQuery",
  ).mockRejectedValue(new Error("not authorized"));
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue(current);
  try {
    const lifecycle = new CommandLifecycle();
    expect(await detailPq(store, "one", "10", lifecycle, false)).toMatchObject({
      name: "first",
    });
    expect(editable).not.toHaveBeenCalled();
    await expect(detailPq(store, "one", "10", lifecycle)).rejects.toMatchObject(
      {
        code: "pq_forbidden",
        message: expect.stringContaining("profile one"),
      },
    );
  } finally {
    authSpy.mockRestore();
    editable.mockRestore();
  }
});

test("listing classifies table factory permission errors without masking other failures", async () => {
  const store = await setup();
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue(
    session([query("10", "first")]),
  );
  const failure = new DhError(
    "pq_failed",
    "The table factory rejected QueryInfo",
    undefined,
    "not authorized",
  );
  const tableSpy = spyOn(queryTable, "openQueryTable").mockRejectedValue(
    failure,
  );
  try {
    await expect(
      listPqs(store, "one", new CommandLifecycle(), {}),
    ).rejects.toMatchObject({
      code: "pq_forbidden",
      exit: 4,
      detail: "not authorized",
    });
    const other = new DhError(
      "pq_failed",
      "The table factory rejected QueryInfo",
      undefined,
      "table unavailable",
    );
    tableSpy.mockRejectedValue(other);
    await expect(
      listPqs(store, "one", new CommandLifecycle(), {}),
    ).rejects.toBe(other);
  } finally {
    tableSpy.mockRestore();
    authSpy.mockRestore();
  }
});

test("listing reports a changed PQ snapshot with retry guidance", async () => {
  const first = query("10", "first");
  const store = await setup();
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue(
    session([first]),
  );
  const tableSpy = spyOn(queryTable, "openQueryTable").mockResolvedValue(
    mockQueryTable([first, query("11", "new")]),
  );
  try {
    await expect(
      listPqs(store, "one", new CommandLifecycle(), {}),
    ).rejects.toMatchObject({
      code: "pq_failed",
      headline: "The PQ list is out of sync",
      hint: "Retry the command.",
      detail: expect.stringContaining("PQ 11"),
    });
  } finally {
    tableSpy.mockRestore();
    authSpy.mockRestore();
  }
});

test("table-backed listing pushes exact filters and snapshots only selected rows", async () => {
  const queries = Array.from({ length: 30 }, (_, index) =>
    query(String(index + 1), `query-${index + 1}`),
  );
  const first = queries[0];
  if (!first) throw new Error("Missing test query");
  Object.defineProperty(first, "envVarEntries", {
    get() {
      throw new Error("Unrequested controller fields must not be read");
    },
  });
  const store = await setup();
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue(
    session(queries),
  );
  const table = mockQueryTable(queries);
  const tableSpy = spyOn(queryTable, "openQueryTable").mockResolvedValue(table);
  try {
    const ctx: Context = {
      store,
      lifecycle: new CommandLifecycle(),
      signal: new AbortController().signal,
      json: true,
      profileFlag: "one",
      noPrompt: true,
      ui: lazyPrompter(false),
      cli: new Command("dh"),
    };
    const preview = await pq.run(ctx, [], { preview: "3" });
    expect(preview.json).toMatchObject({
      total_items: 30,
      omitted_items: 27,
      item_ranges: [
        { start: 0, end: 2 },
        { start: 29, end: 30 },
      ],
    });
    expect(table.snapshots).toEqual([[0, 1, 29]]);
    const fieldPreview = await pq.run(ctx, [], {
      head: "1",
      fieldPreview: "1",
    });
    expect(fieldPreview.json).toMatchObject({
      items: [{ name: "query-1" }],
      total_fields: PQ_FIELDS.length,
      omitted_fields: PQ_FIELDS.length - 1,
    });
    expect(table.snapshots[1]).toEqual([0]);
    const filtered = await pq.run(ctx, [], {
      filter: 'name = "query-25"',
      fields: "name,serial",
    });
    expect(filtered.json).toMatchObject({
      total_items: 1,
      items: [{ name: "query-25", serial: "25" }],
    });
    expect(table.snapshots[2]).toEqual([0]);
    const sorted = await pq.run(ctx, [], {
      sort: "name desc",
      head: "2",
      fields: "name",
    });
    expect(sorted.json).toMatchObject({
      total_items: 30,
      items: [{ name: "query-9" }, { name: "query-8" }],
    });
    expect(table.snapshots[3]).toEqual([0, 1]);
  } finally {
    tableSpy.mockRestore();
    authSpy.mockRestore();
  }
});

test("table-backed field previews use the full schema in both projection passes", async () => {
  const queries = [query("10", "first"), query("11", "second")];
  const store = await setup();
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue(
    session(queries),
  );
  const table = mockQueryTable(queries);
  const tableSpy = spyOn(queryTable, "openQueryTable").mockResolvedValue(table);
  try {
    const ctx: Context = {
      store,
      lifecycle: new CommandLifecycle(),
      signal: new AbortController().signal,
      json: true,
      profileFlag: "one",
      noPrompt: true,
      ui: lazyPrompter(false),
      cli: new Command("dh"),
    };
    const preview = await pq.run(ctx, [], { head: "1", fieldPreview: "2" });
    expect(preview.json).toMatchObject({
      items: [{ name: "first" }],
      total_items: 2,
      omitted_items: 1,
      total_fields: PQ_FIELDS.length,
      omitted_fields: PQ_FIELDS.length - 2,
      unmatched_fields: ["designated.objects"],
    });
    const all = await pq.run(ctx, [], { head: "1", fieldPreview: "all" });
    expect(all.json).toMatchObject({
      items: [{ name: "first", serial: "10", enabled: true }],
      total_fields: PQ_FIELDS.length,
      omitted_fields: 0,
      unmatched_fields: expect.arrayContaining(["scriptCode"]),
    });
    expect(table.snapshots).toEqual([[0], [0]]);
  } finally {
    tableSpy.mockRestore();
    authSpy.mockRestore();
  }
});

test("QueryInfo waits for the initial visible controller rows", async () => {
  const lifecycle = new CommandLifecycle();
  let size = 0;
  let listener: (() => void) | undefined;
  const table = {
    get size() {
      return size;
    },
    addEventListener: (_name: string, callback: () => void) => {
      listener = callback;
      return () => {
        listener = undefined;
      };
    },
  } as unknown as Parameters<typeof waitForQueryInfo>[0];
  const ready = waitForQueryInfo(
    table,
    session([query("1", "one")]),
    lifecycle,
  );
  expect(listener).toBeDefined();
  size = 1;
  listener?.();
  await ready;
  expect(listener).toBeUndefined();
});

test("Community sessions reject discovery", async () => {
  const store = await setup();
  const authSpy = spyOn(auth, "requireAuth").mockResolvedValue({
    origin: "https://example.test",
    kind: "community",
    cacheRoot: "/tmp",
    user: "alice",
  });
  try {
    await expect(
      discoverPqs(store, undefined, new CommandLifecycle()),
    ).rejects.toMatchObject({ code: "pq_unsupported" });
  } finally {
    authSpy.mockRestore();
  }
});
