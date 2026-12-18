import type { dh } from "@deephaven/jsapi-types";
import type {
  QueryInfo,
  ReplicaStatus,
} from "@deephaven-enterprise/jsapi-types";
import type { CommandLifecycle } from "../../cli/lifecycle.ts";
import { DhError, reasonOf, timeoutMs, withTimeout } from "../../errors.ts";
import { BIN } from "../../version.ts";
import { findByName } from "../auth/profile.ts";
import { requireAuth } from "../auth/session.ts";
import type { Session } from "../auth/signin.ts";
import type { Store } from "../auth/store.ts";
import {
  type FilterExpression,
  filterPredicate,
  parseFilter,
  ranges,
  type ShapedCollection,
  type ShapingOptions,
  shapeCollection,
  sortFields,
} from "../collection/shaping.ts";
import {
  snapshotTableSelection,
  tableFilter,
  tableFilterComplete,
} from "../collection/table.ts";
import { PQ_FIELDS, PQ_LIST_FIELDS } from "./fields.ts";
import { openQueryTable } from "./query-table.ts";

interface Selections {
  selected: Record<string, string>;
}
const EMPTY: Selections = { selected: {} };
const TABLE_FILTER_FIELDS: Readonly<Record<string, string>> = {
  name: "Name",
  serial: "Serial",
  owner: "Owner",
  server: "DbServerName",
  enabled: "Enabled",
  heapSizeGb: "HeapSize",
};

/** Snapshot replica properties explicitly: JS API objects expose getters. */
function replicaInfo(replica: ReplicaStatus): Record<string, unknown> {
  return {
    status: replica.status,
    runningVersion: replica.runningVersion,
    numberFailures: replica.numberFailures,
    workerHost: replica.workerHost,
    workerName: replica.workerName,
    processInfoId: replica.processInfoId,
    grpcUrl: replica.grpcUrl,
    websocketUrl: replica.websocketUrl,
    ideUrl: replica.ideUrl,
    jsApiUrl: replica.jsApiUrl,
    communityPort: replica.communityPort,
    websocketPort: replica.websocketPort,
    workerPort: replica.workerPort,
    dispatcherHost: replica.dispatcherHost,
    dispatcherPort: replica.dispatcherPort,
    initStartTime: replica.initStartTime?.asDate().toISOString() ?? null,
    initEndTime: replica.initEndTime?.asDate().toISOString() ?? null,
    lastUpdateTime: replica.lastUpdateTime?.asDate().toISOString() ?? null,
    lastModifiedByAuthenticated: replica.lastModifiedByAuthenticated,
    errorMessage: replica.errorMessage,
    shortCauses: replica.shortCauses,
    fullStackTrace: replica.fullStackTrace,
    objects: replica.objects.map((object) => ({
      name: object.name,
      type: object.type,
    })),
  };
}

/** Copy documented query properties except separately fetched script code. */
export function snapshotQuery(query: QueryInfo): Record<string, unknown> {
  return {
    name: query.name,
    serial: query.serial,
    type: query.type,
    status: query.designated?.status ?? "Unknown",
    enabled: query.enabled,
    displayable: query.displayable,
    owner: query.owner,
    configVersion: query.configVersion ?? null,
    server: query.dbServerName,
    language: query.scriptLanguage,
    heapSizeGb: query.heapSize,
    dbServerName: query.dbServerName,
    workerKind: query.workerKind,
    scriptLanguage: query.scriptLanguage,
    scriptPath: query.scriptPath,
    heapSize: query.heapSize,
    additionalMemory: query.additionalMemory,
    dataMemoryRatio: query.dataMemoryRatio,
    jvmProfile: query.jvmProfile,
    jvmArguments: [...query.jvmArguments],
    classpathAdditions: [...query.classpathAdditions],
    envVarEntries: [...query.envVarEntries],
    enableGcLogs: query.enableGcLogs,
    timeout: query.timeout,
    genericWorkerControl: query.genericWorkerControl,
    kubernetesControl: query.kubernetesControl,
    pythonControl: query.pythonControl,
    typeSpecificFields: query.typeSpecificFields,
    scheduling: [...query.scheduling],
    schedulingStartTime: query.schedulingStartTime,
    schedulingEndTime: query.schedulingEndTime,
    schedulingTimeZone: query.schedulingTimeZone,
    schedulingDetails: query.schedulingDetails,
    replicaCount: query.replicaCount,
    spareCount: query.spareCount,
    assignmentPolicy: query.assignmentPolicy,
    assignmentPolicyParams: query.assignmentPolicyParams,
    replicas: query.replicas.map(replicaInfo),
    spares: query.spares.map(replicaInfo),
    designated: query.designated ? replicaInfo(query.designated) : null,
    adminGroups: [...query.adminGroups],
    viewerGroups: [...query.viewerGroups],
    restartUsers: query.restartUsers,
  };
}

/** Return the Enterprise client or reject PQ access on Community servers. */
function enterprise(session: Session) {
  if (!session.enterprise) {
    throw new DhError(
      "pq_unsupported",
      "Persistent queries require an Enterprise server",
    );
  }
  return session.enterprise.client;
}

/** Select only persistent queries from the initial controller subscription. */
export function knownQueries(session: Session): QueryInfo[] {
  const client = enterprise(session);
  try {
    return client
      .getKnownConfigs()
      .filter((query) => query.type !== "InteractiveConsole");
  } catch (error) {
    throw discoveryError(error, "list PQs", session);
  }
}

/** Translate discovery failures into user-facing PQ or connection errors. */
function discoveryError(
  error: unknown,
  operation: string,
  session: Session,
): DhError {
  if (error instanceof DhError && error.code !== "pq_failed") return error;
  const detail = error instanceof DhError ? error.detail : reasonOf(error);
  if (/not authorized|permission|forbidden/i.test(detail ?? "")) {
    return new DhError(
      "pq_forbidden",
      `The server denied permission to ${operation} on profile ${session.profileName ?? session.origin}`,
      undefined,
      detail,
    );
  }
  if (error instanceof DhError) return error;
  if (/\bECONN(?:REFUSED|RESET)\b|^UNAVAILABLE$/i.test(detail ?? "")) {
    return new DhError(
      "server_unreachable",
      `Could not ${operation}`,
      undefined,
      detail,
    );
  }
  return new DhError("pq_failed", `Could not ${operation}`, undefined, detail);
}

/** Parse exact names and canonical decimal signed-64-bit serials. */
export function resolveQuery(queries: QueryInfo[], target: string): QueryInfo {
  let matches: QueryInfo[];
  if (target.startsWith("name:")) {
    matches = queries.filter((query) => query.name === target.slice(5));
  } else if (/^\d+$/.test(target)) {
    const serial = BigInt(target);
    if (serial > 9223372036854775807n)
      throw new DhError("usage", "PQ serial exceeds the signed 64-bit range");
    matches = queries.filter((query) => query.serial === serial.toString());
  } else {
    matches = queries.filter((query) => query.name === target);
  }
  if (matches.length > 1)
    throw new DhError(
      "usage",
      `PQ name "${target}" is ambiguous`,
      "Use its serial instead.",
    );
  const found = matches[0];
  if (!found)
    throw new DhError(
      "pq_not_found",
      `PQ "${target}" was not found`,
      `Run \`${BIN} pq\` to list PQs.`,
    );
  return found;
}

/** Resolve the selection storage key for a saved profile or environment login. */
async function selectionKey(store: Store, session: Session): Promise<string> {
  if (session.profileName) {
    const { config } = await store.read();
    const profile = findByName(config, session.profileName);
    if (!profile)
      throw new DhError(
        "pq_failed",
        `Profile "${session.profileName}" no longer exists`,
      );
    return `profile:${profile[0]}`;
  }
  return `environment:${JSON.stringify([session.origin, session.user, session.operateAs ?? session.user])}`;
}

/** Authenticate and load visible queries and the current profile's selection. */
export async function discoverPqs(
  store: Store,
  profile: string | undefined,
  lifecycle: CommandLifecycle,
) {
  const session = await requireAuth(profile, store, lifecycle);
  const queries = knownQueries(session);
  const key = await selectionKey(store, session);
  const selection = (await store.readPqData(EMPTY)).selected[key];
  return { session, queries, key, selection };
}

/** Wait for QueryInfo to reach the visible controller count, or time out or abort. */
export async function waitForQueryInfo(
  table: dh.Table,
  session: Session,
  lifecycle: CommandLifecycle,
): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    let timer: ReturnType<typeof setTimeout>;
    const cleanup = () => {
      clearTimeout(timer);
      removeListener();
      lifecycle.signal.removeEventListener("abort", aborted);
    };
    const check = () => {
      try {
        const expected = knownQueries(session).filter(
          (query) => query.displayable,
        ).length;
        if (table.size >= expected) {
          cleanup();
          resolve();
        }
      } catch (error) {
        cleanup();
        reject(error);
      }
    };
    const aborted = () => {
      cleanup();
      reject(lifecycle.signal.reason);
    };
    const removeListener = table.addEventListener("sizechanged", check);
    timer = setTimeout(() => {
      cleanup();
      reject(
        new DhError(
          "pq_failed",
          "Timed out waiting for the initial QueryInfo update",
        ),
      );
    }, timeoutMs());
    lifecycle.signal.addEventListener("abort", aborted, { once: true });
    if (lifecycle.signal.aborted) aborted();
    else check();
  });
}

interface QueryTablePlan {
  filter: FilterExpression | undefined;
  fast: boolean;
}

interface QuerySnapshot {
  scalarRows: Record<string, unknown>[];
  matching: QueryInfo[];
  indexes: number[];
  total: number;
}

/** Restrict QueryInfo to visible PQs and wait for its initial update. */
async function prepareQueryTable(
  table: dh.Table,
  api: typeof dh,
  session: Session,
  lifecycle: CommandLifecycle,
): Promise<dh.FilterCondition[]> {
  const predicates = [table.findColumn("Parent").filter().isNull()];
  const consoleSerials = new Set(
    enterprise(session)
      .getKnownConfigs()
      .filter((query) => query.type === "InteractiveConsole")
      .map((query) => query.serial),
  );
  if (consoleSerials.size) {
    predicates.push(
      table
        .findColumn("Serial")
        .filter()
        .notIn(
          [...consoleSerials].map((serial) => api.FilterValue.ofString(serial)),
        ),
    );
  }
  await withTimeout(
    table.batch(() => table.applyFilter(predicates)),
    timeoutMs(),
    () => new DhError("server_unreachable", "Timed out preparing QueryInfo"),
  );
  await waitForQueryInfo(table, session, lifecycle);
  return predicates;
}

/** Push compatible filters and sorting to QueryInfo before selecting rows. */
async function applyQuerySelection(
  table: dh.Table,
  api: typeof dh,
  predicates: dh.FilterCondition[],
  options: ShapingOptions,
): Promise<QueryTablePlan> {
  const filter =
    options.filter === undefined
      ? undefined
      : parseFilter(options.filter, PQ_FIELDS);
  const sorting =
    options.sort === undefined ? [] : sortFields(options.sort, PQ_FIELDS);
  const engineSort = sorting.every(
    (field) =>
      field.path !== "serial" && TABLE_FILTER_FIELDS[field.path] !== undefined,
  );
  const fast =
    (!filter || tableFilterComplete(filter, TABLE_FILTER_FIELDS)) &&
    engineSort &&
    !options.reverse;
  if (filter) {
    const pushed = tableFilter(filter, table, api, TABLE_FILTER_FIELDS);
    if (pushed) predicates.push(pushed);
  }
  await withTimeout(
    table.batch(() => {
      table.applyFilter(predicates);
      if (fast && sorting.length) {
        table.applySort(
          sorting.map((field) => {
            const column = TABLE_FILTER_FIELDS[field.path];
            if (!column)
              throw new DhError(
                "pq_failed",
                `Cannot sort QueryInfo by ${field.path}`,
              );
            const sort = table.findColumn(column).sort();
            return field.descending ? sort.desc() : sort.asc();
          }),
        );
      }
    }),
    timeoutMs(),
    () => new DhError("server_unreachable", "Timed out filtering QueryInfo"),
  );
  return { filter, fast };
}

/** Freeze QueryInfo, closing a table that arrives after the timeout. */
async function freezeQueryTable(table: dh.Table): Promise<dh.Table> {
  let timedOut = false;
  return await withTimeout(
    table.freeze().then((result) => {
      if (timedOut) result.close();
      return result;
    }),
    timeoutMs(),
    () => {
      timedOut = true;
      return new DhError("server_unreachable", "Timed out freezing QueryInfo");
    },
  );
}

/** Read the selected table rows and match them to the controller snapshot. */
async function readQuerySnapshot(
  frozen: dh.Table,
  api: typeof dh,
  queries: QueryInfo[],
  options: ShapingOptions,
  fast: boolean,
): Promise<QuerySnapshot> {
  const serialColumn = frozen.findColumn("Serial");
  const columns = {
    name: frozen.findColumn("Name"),
    owner: frozen.findColumn("Owner"),
    server: frozen.findColumn("DbServerName"),
    enabled: frozen.findColumn("Enabled"),
    language: frozen.findColumn("Language"),
    heapSizeGb: frozen.findColumn("HeapSize"),
  };
  const { rows, indexes, total } = await snapshotTableSelection(
    frozen,
    api,
    [serialColumn, ...Object.values(columns)],
    options,
    fast,
  );
  const bySerial = new Map(queries.map((query) => [query.serial, query]));
  const matching = rows.map((row) => {
    const serial = String(row.get(serialColumn));
    const query = bySerial.get(serial);
    if (query) return query;
    throw new DhError(
      "pq_failed",
      "The PQ list is out of sync",
      "Retry the command.",
      `QueryInfo contains PQ ${serial} absent from the controller snapshot`,
    );
  });
  const scalarRows = matching.map((query, index) => ({
    name: rows[index]?.get(columns.name),
    serial: query.serial,
    status: query.designated?.status ?? "Unknown",
    owner: rows[index]?.get(columns.owner),
    server: rows[index]?.get(columns.server),
    enabled: rows[index]?.get(columns.enabled),
    language: rows[index]?.get(columns.language) || null,
    heapSizeGb: rows[index]?.get(columns.heapSizeGb),
  }));
  return { scalarRows, matching, indexes, total };
}

/** Project controller fields only for selected rows. */
function projectQueryFields(
  shaped: ShapedCollection,
  scalarRows: Record<string, unknown>[],
  selectedQueries: (QueryInfo | undefined)[],
  options: ShapingOptions,
): void {
  const needsControllerFields = shaped.fieldIndexes.some((index) => {
    const path = shaped.fields[index];
    return path !== undefined && !Object.hasOwn(scalarRows[0] ?? {}, path);
  });
  const projected = shapeCollection(
    selectedQueries.map((query, index) => {
      if (!query)
        throw new DhError("pq_failed", "QueryInfo changed while listing PQs");
      return {
        ...(needsControllerFields ? snapshotQuery(query) : {}),
        ...scalarRows[shaped.indexes[index] ?? -1],
      };
    }),
    PQ_FIELDS,
    PQ_LIST_FIELDS,
    {
      fields: options.fields,
      fieldPreview: options.fieldPreview,
      preview: "all",
    },
  );
  shaped.result.items = projected.result.items;
  if (projected.result.unmatched_fields)
    shaped.result.unmatched_fields = projected.result.unmatched_fields;
  else delete shaped.result.unmatched_fields;
}

/** Shape the snapshot, including projection and the selected PQ marker. */
function shapeQuerySnapshot(
  snapshot: QuerySnapshot,
  selection: string | undefined,
  options: ShapingOptions,
  plan: QueryTablePlan,
): { shaped: ShapedCollection; selectedIndex: number | null } {
  const { scalarRows, matching, indexes, total } = snapshot;
  const { fast, filter } = plan;
  if (fast && filter && scalarRows.some((row) => !filterPredicate(filter)(row)))
    throw new DhError(
      "pq_failed",
      "QueryInfo returned rows inconsistent with the requested filter",
    );
  const shaped = shapeCollection(
    scalarRows,
    PQ_FIELDS,
    PQ_LIST_FIELDS,
    fast
      ? {
          ...options,
          filter: undefined,
          sort: undefined,
          preview: "all",
          head: undefined,
          tail: undefined,
          viewport: undefined,
        }
      : options,
  );
  const selectedQueries = shaped.indexes.map((index) => matching[index]);
  projectQueryFields(shaped, scalarRows, selectedQueries, options);
  if (fast) {
    shaped.result.item_ranges = ranges(indexes);
    shaped.result.total_items = total;
    shaped.result.omitted_items = total - indexes.length;
    shaped.result.is_complete =
      shaped.result.omitted_items === 0 && shaped.result.omitted_fields === 0;
  }
  const selected = selectedQueries.findIndex(
    (query) => query?.serial === selection,
  );
  return { shaped, selectedIndex: selected < 0 ? null : selected };
}

/** List the visible QueryInfo rows, pushing compatible predicates to the engine. */
export async function listPqs(
  store: Store,
  profile: string | undefined,
  lifecycle: CommandLifecycle,
  options: ShapingOptions,
): Promise<{ shaped: ShapedCollection; selectedIndex: number | null }> {
  const { session, queries, selection } = await discoverPqs(
    store,
    profile,
    lifecycle,
  );
  try {
    const { table, api } = await openQueryTable(session, lifecycle);
    const predicates = await prepareQueryTable(table, api, session, lifecycle);
    const plan = await applyQuerySelection(table, api, predicates, options);
    const frozen = await freezeQueryTable(table);
    try {
      lifecycle.signal.throwIfAborted();
      const snapshot = await readQuerySnapshot(
        frozen,
        api,
        queries,
        options,
        plan.fast,
      );
      return shapeQuerySnapshot(snapshot, selection, options, plan);
    } finally {
      frozen.close();
    }
  } catch (error) {
    throw discoveryError(error, "list PQs", session);
  }
}

/** Resolve a PQ and persist its serial as the current profile's selection. */
export async function selectPq(
  store: Store,
  profile: string | undefined,
  target: string,
  lifecycle: CommandLifecycle,
): Promise<void> {
  if (!target)
    throw new DhError(
      "usage",
      "A PQ is required",
      `Run \`${BIN} pq use <pq>\`.`,
    );
  const { queries, key } = await discoverPqs(store, profile, lifecycle);
  const query = resolveQuery(queries, target);
  await store.updatePqData(EMPTY, (data) => {
    data.selected[key] = query.serial;
  });
}

/** Fetch a target or selected PQ, loading editable script code only when requested. */
export async function detailPq(
  store: Store,
  profile: string | undefined,
  target: string | undefined,
  lifecycle: CommandLifecycle,
  includeScriptCode = true,
): Promise<Record<string, unknown>> {
  const { session, queries, selection } = await discoverPqs(
    store,
    profile,
    lifecycle,
  );
  const selected = target ?? selection;
  if (!selected)
    throw new DhError(
      "pq_required",
      "No PQ is selected",
      `Run \`${BIN} pq use <pq>\`.`,
    );
  let query: QueryInfo;
  try {
    query = resolveQuery(queries, selected);
  } catch (error) {
    if (
      target === undefined &&
      error instanceof DhError &&
      error.code === "pq_not_found"
    ) {
      throw new DhError(
        "pq_not_found",
        `Selected PQ ${selected} was not found`,
        `Run \`${BIN} pq use <pq>\` to select another PQ.`,
      );
    }
    throw error;
  }
  const snapshot = snapshotQuery(query);
  if (!includeScriptCode) return snapshot;
  let scriptCode: string | null;
  try {
    const editable = await withTimeout(
      enterprise(session).getEditableQuery(query.serial),
      timeoutMs(),
      () => new DhError("server_unreachable", "Timed out reading PQ details"),
    );
    scriptCode = editable.scriptCode;
  } catch (error) {
    throw discoveryError(error, `read PQ ${query.serial}`, session);
  }
  return { ...snapshot, scriptCode };
}
