import type { dh } from "@deephaven/jsapi-types";
import type { CommandLifecycle } from "../../cli/lifecycle.ts";
import { DhError, timeoutMs, withTimeout } from "../../errors.ts";
import type { RegisteredView, ViewRegistry } from "../../plugins/registry.ts";
import type {
  HostObject,
  ProfileInfo,
  ShownObject,
  ViewRunner,
} from "../../plugins/views.ts";
import type { Store } from "../auth/store.ts";
import { openConsoleConnection, resolveExecTarget } from "../console/exec.ts";

/** A console object: its name and the type the server gives it. */
export interface ObjectEntry {
  name: string;
  type: string;
}

/** The console `dh object` targets, and its objects. */
export interface ObjectConsole {
  connection: dh.IdeConnection;
  profile: ProfileInfo;
  objects: ObjectEntry[];
}

/** An object an id led to; its value is fetched only when something needs it. */
export interface LocatedObject {
  /** Its console name, or null when reached through a locator. */
  name: string | null;
  id: string;
  type: string;
  /** Fetches the object, once. */
  host(): Promise<HostObject>;
}

function timedOut(what: string): () => DhError {
  return () => new DhError("server_unreachable", `Timed out while ${what}`);
}

/** Opens the console's connection, without creating a console, and lists its objects. */
export async function openObjectConsole(
  store: Store,
  target: string | undefined,
  profileFlag: string | undefined,
  lifecycle: CommandLifecycle,
): Promise<ObjectConsole> {
  const { session, console } = await resolveExecTarget(
    store,
    target,
    profileFlag,
    lifecycle,
    false,
  );
  const deadline = new AbortController();
  const signal = AbortSignal.any([lifecycle.signal, deadline.signal]);
  const connection = await withTimeout(
    openConsoleConnection(session, console, lifecycle, signal),
    timeoutMs(),
    () => {
      const error = timedOut("opening the console")();
      deadline.abort(error);
      return error;
    },
  );
  const objects = await withTimeout(
    listObjects(connection),
    timeoutMs(),
    timedOut("listing the console's objects"),
  );
  return {
    connection,
    objects,
    profile: {
      name: session.profileName ?? "",
      server: session.origin,
      kind: session.community ? "community" : "enterprise",
      user: session.user,
    },
  };
}

/** The console's objects, as the server first reports them. */
function listObjects(connection: dh.IdeConnection): Promise<ObjectEntry[]> {
  return new Promise((resolve) => {
    let remove: (() => void) | undefined;
    let done = false;
    remove = connection.subscribeToFieldUpdates((changes) => {
      if (done) return;
      done = true;
      // The first report can arrive before subscribeToFieldUpdates returns.
      queueMicrotask(() => remove?.());
      resolve(
        changes.created.map((d) => ({ name: d.name, type: String(d.type) })),
      );
    });
  });
}

/** Fetches a console object, closing it when the command ends. */
async function fetchObject(
  connection: dh.IdeConnection,
  entry: ObjectEntry,
  lifecycle: CommandLifecycle,
): Promise<HostObject> {
  const value = (await withTimeout(
    connection.getObject({ name: entry.name, type: entry.type }),
    timeoutMs(),
    timedOut(`fetching ${entry.name}`),
  )) as dh.Table | dh.Widget;
  lifecycle.onCleanup(() => value.close());
  return { type: entry.type, value };
}

const SEGMENT = /^([a-z][a-z0-9-]*):(.+)$/;

/** `Views: `dh object <view> <id>`, …`, or the view's `--help` when it needs options. */
export function viewsHint(views: RegisteredView[], id: string): string {
  return `Views: ${views
    .map((v) =>
      v.spec.options.some((o) => o.required)
        ? `\`dh object ${v.spec.name} --help\``
        : `\`dh object ${v.spec.name} ${id}\``,
    )
    .join(", ")}`;
}

/** `No dh object view <name>`, listing the views there are. */
export function unknownViewError(
  name: string,
  registry: ViewRegistry,
): DhError {
  return new DhError(
    "usage",
    `No dh object view ${name}`,
    `Views: ${registry
      .all()
      .map((v) => `\`${v.spec.name}\``)
      .join(", ")}`,
  );
}

/**
 * Follows `id`, `<name>[/<view>:<locator>]...`: the named object, then each
 * segment's resolver in turn. Returns the last object.
 */
export async function locateObject(
  id: string,
  console: ObjectConsole,
  registry: ViewRegistry,
  runner: ViewRunner,
  lifecycle: CommandLifecycle,
): Promise<LocatedObject> {
  const [name = "", ...rest] = id.split("/");
  const segments = rest.map((segment) => {
    const match = SEGMENT.exec(segment);
    if (!match) {
      throw new DhError(
        "usage",
        `Segment \`${segment}\` isn't \`<view>:<locator>\``,
      );
    }
    return { view: match[1] as string, locator: match[2] as string };
  });
  const entry = console.objects.find((o) => o.name === name);
  if (!entry) {
    throw new DhError(
      "not_found",
      `No object ${name}`,
      "Run `dh object` to list objects.",
    );
  }
  let current: LocatedObject = located(name, name, entry.type, () =>
    fetchObject(console.connection, entry, lifecycle),
  );
  for (const { view: viewName, locator } of segments) {
    const view = registry.get(viewName);
    if (!view) throw unknownViewError(viewName, registry);
    if (!view.spec.types.includes(current.type)) {
      const resolvers = registry
        .forType(current.type)
        .filter((v) => v.spec.resolver)
        .map((v) => `\`${current.id}/${v.spec.name}:${locator}\``);
      throw new DhError(
        "usage",
        `${current.id} is ${current.type}, which ${viewName} doesn't show`,
        resolvers.length ? `Use ${resolvers.join(", ")}.` : undefined,
      );
    }
    if (!view.spec.resolver) {
      throw new DhError("usage", `The ${viewName} view has no resolver`);
    }
    const parent = current;
    const shown: ShownObject = {
      name: parent.name,
      id: parent.id,
      ...(await parent.host()),
    };
    const next = await runner.resolve(view, shown, locator);
    if (!next) {
      throw new DhError("not_found", `${parent.id} has no object ${locator}`);
    }
    current = located(
      null,
      `${parent.id}/${viewName}:${locator}`,
      next.type,
      () => Promise.resolve(next),
    );
  }
  return current;
}

function located(
  name: string | null,
  id: string,
  type: string,
  fetch: () => Promise<HostObject>,
): LocatedObject {
  let host: Promise<HostObject> | undefined;
  return {
    name,
    id,
    type,
    host: () => {
      host ??= fetch();
      return host;
    },
  };
}
