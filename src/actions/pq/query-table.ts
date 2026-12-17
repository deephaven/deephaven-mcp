import type { dh } from "@deephaven/jsapi-types";
import {
  getCoreConnection,
  QUERY_CONFIG_TABLE,
  WEB_CLIENT_DATA_CORE_QUERY,
  WEB_CLIENT_TABLE_FACTORY_NAME,
  WEB_CLIENT_TABLE_FACTORY_TYPE,
} from "@deephaven-enterprise/jsapi-nodejs";
import type { CommandLifecycle } from "../../cli/lifecycle.ts";
import { DhError, timeoutMs, withTimeout } from "../../errors.ts";
import type { Session } from "../auth/signin.ts";
import { createCorePlusManager } from "../console/core.ts";

/** Open the per-user QueryInfo table without the vendor helper's unhandled async failures. */
export async function openQueryTable(
  session: Session,
  lifecycle: CommandLifecycle,
): Promise<{ table: dh.Table; api: typeof dh }> {
  if (!session.enterprise)
    throw new DhError(
      "pq_unsupported",
      "Persistent queries require an Enterprise server",
    );
  const { client } = session.enterprise;
  const query = client
    .getKnownConfigs()
    .find((item) => item.name === WEB_CLIENT_DATA_CORE_QUERY);
  if (!query?.designated)
    throw new DhError("pq_failed", "The WebClientData worker is not available");
  const manager = await createCorePlusManager(
    session,
    lifecycle,
    lifecycle.signal,
  );
  let connectionTimedOut = false;
  const connection = await withTimeout(
    getCoreConnection({ query, corePlusManager: manager }).then((result) => {
      if (connectionTimedOut) result.close();
      return result;
    }),
    timeoutMs(),
    () => {
      connectionTimedOut = true;
      return new DhError(
        "server_unreachable",
        "Timed out connecting to WebClientData",
      );
    },
  );
  const api = await manager.getApi(query.workerKind, query.designated.jsApiUrl);
  let widgetTimedOut = false;
  const widget: dh.Widget = await withTimeout(
    connection
      .getObject({
        type: WEB_CLIENT_TABLE_FACTORY_TYPE,
        name: WEB_CLIENT_TABLE_FACTORY_NAME,
      })
      .then((result: dh.Widget) => {
        if (widgetTimedOut) result.close();
        return result;
      }),
    timeoutMs(),
    () => {
      widgetTimedOut = true;
      return new DhError(
        "server_unreachable",
        "Timed out opening the table factory",
      );
    },
  );
  try {
    lifecycle.signal.throwIfAborted();
    const id = crypto.randomUUID();
    const event = widget.nextEvent<dh.WidgetMessageDetails>(
      "message",
      timeoutMs(),
    );
    widget.sendMessage(
      JSON.stringify({
        id,
        user: session.operateAs ?? session.user,
        tableNames: [QUERY_CONFIG_TABLE],
      }),
    );
    const { detail } = await event;
    const response: unknown = JSON.parse(detail.getDataAsString());
    if (
      !response ||
      typeof response !== "object" ||
      !("id" in response) ||
      response.id !== id
    )
      throw new DhError("pq_failed", "Invalid response from the table factory");
    if ("error" in response && response.error)
      throw new DhError(
        "pq_failed",
        "The table factory rejected QueryInfo",
        undefined,
        String(response.error),
      );
    const object = detail.exportedObjects[0];
    if (!object)
      throw new DhError(
        "pq_failed",
        "The table factory did not return QueryInfo",
      );
    let tableTimedOut = false;
    const table: dh.Table = await withTimeout(
      object.fetch().then((result: dh.Table) => {
        if (tableTimedOut) result.close();
        return result;
      }),
      timeoutMs(),
      () => {
        tableTimedOut = true;
        return new DhError(
          "server_unreachable",
          "Timed out fetching QueryInfo",
        );
      },
    );
    try {
      lifecycle.signal.throwIfAborted();
      lifecycle.onCleanup(() => table.close());
    } catch (error) {
      table.close();
      throw error;
    }
    return { table, api };
  } finally {
    widget.close();
  }
}
