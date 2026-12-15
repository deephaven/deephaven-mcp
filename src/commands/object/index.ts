import { Option } from "commander";
import {
  type LocatedObject,
  locateObject,
  type ObjectConsole,
  openObjectConsole,
  unknownViewError,
  viewsHint,
} from "../../actions/object/objects.ts";
import {
  type CommandSpec,
  type Context,
  defineCommand,
} from "../../cli/command.ts";
import { DhError } from "../../errors.ts";
import { builtinPlugins } from "../../plugins/builtins.ts";
import { type RegisteredView, ViewRegistry } from "../../plugins/registry.ts";
import {
  type OptionValues,
  type ViewOutput,
  ViewRunner,
} from "../../plugins/views.ts";
import {
  checkOptions,
  commanderOption,
  missingRequired,
  optionValues,
} from "./options.ts";

interface ObjectOptions {
  console?: string;
}

/** On `dh object`; its subcommands take it too. */
const consoleOption = () =>
  new Option("--console <shortcode-or-id>", "Console whose objects to use.");

const ID_ARG = {
  name: "<object-id>",
  description: "The object's name, then any `/<view>:<locator>` segments.",
};

/** The views `dh object` offers: the built-in plugins'. */
function registry(): ViewRegistry {
  return new ViewRegistry(
    builtinPlugins().map((p) => ({ ...p, builtin: true })),
  );
}

/** Opens the console, then follows `id` to its object. */
async function locate(
  ctx: Context,
  views: ViewRegistry,
  id: string,
  target: string | undefined,
): Promise<{
  console: ObjectConsole;
  runner: ViewRunner;
  object: LocatedObject;
}> {
  const console = await openObjectConsole(
    ctx.store,
    target,
    ctx.profileFlag,
    ctx.lifecycle,
  );
  const runner = new ViewRunner(views, ctx.lifecycle, console.profile);
  const object = await locateObject(id, console, views, runner, ctx.lifecycle);
  return { console, runner, object };
}

/** Runs `view` on `object`. */
async function show(
  ctx: Context,
  runner: ViewRunner,
  view: RegisteredView,
  object: LocatedObject,
  options: OptionValues,
): Promise<ViewOutput> {
  return await runner.show(
    view,
    { name: object.name, id: object.id, ...(await object.host()) },
    options,
    ctx.json,
  );
}

/** `dh object <view> <object-id>`. */
function viewCommand(
  view: RegisteredView,
  views: ViewRegistry,
): CommandSpec<never> {
  return defineCommand<ObjectOptions & Record<string, unknown>>({
    name: view.spec.name,
    description: view.spec.description,
    help: view.spec.help,
    args: [ID_ARG],
    options: view.spec.options.map((o) => commanderOption(o)),
    async run(ctx, [id = ""], opts) {
      const { runner, object } = await locate(ctx, views, id, opts.console);
      if (!view.spec.types.includes(object.type)) {
        throw new DhError(
          "usage",
          `${object.id} is ${object.type}`,
          otherViewsHint(views.forType(object.type), object.id),
        );
      }
      const output = await show(
        ctx,
        runner,
        view,
        object,
        optionValues(view.spec, opts),
      );
      return { human: output.lines ?? [], json: output.json };
    },
  }) as CommandSpec<never>;
}

/** Where to look instead, for an object the chosen view doesn't show. */
function otherViewsHint(others: RegisteredView[], id: string): string {
  const [only] = others;
  if (only && others.length === 1) {
    return `Use \`dh object ${only.spec.name} ${id}\`.`;
  }
  if (others.length) return viewsHint(others, id);
  return `Use \`dh object detail ${id}\`.`;
}

/** `dh object detail <object-id>`: the type, then the one view's output or which views to use. */
function detailCommand(views: ViewRegistry): CommandSpec<never> {
  // Every view's options, checked once the object's type says which view runs.
  const seen = new Set<string>();
  const options = views
    .all()
    .flatMap((v) => v.spec.options)
    .filter((o) => !seen.has(o.key) && seen.add(o.key))
    .map((o) => commanderOption(o, true));
  return defineCommand<ObjectOptions & Record<string, unknown>>({
    name: "detail",
    description:
      "Show any object's type, then what its view shows or which views to use.",
    help: "Takes the options of the object's view, such as `--reverse` for a table.",
    args: [ID_ARG],
    options,
    async run(ctx, [id = ""], opts) {
      const given = ctx.given.filter((key) => key !== "console");
      const { runner, object } = await locate(ctx, views, id, opts.console);
      const shows = views.forType(object.type);
      const view = shows.length === 1 ? shows[0] : undefined;
      const json = {
        type: object.type,
        views: shows.map((v) => v.spec.name),
        output: null as Record<string, unknown> | null,
      };
      const human = [`type: ${object.type}`];
      if (!view) {
        if (given.length) {
          throw new DhError(
            "usage",
            `No single view shows ${object.type}, so its options don't apply`,
            shows.length ? viewsHint(shows, object.id) : undefined,
          );
        }
        if (shows.length) human.push("", viewsHint(shows, object.id));
        return { human, json };
      }
      if (missingRequired(view.spec, given)) {
        human.push("", `Needs options: \`dh object ${view.spec.name} --help\``);
        return { human, json };
      }
      const values = checkOptions(view.spec, opts, given);
      const output = await show(ctx, runner, view, object, values);
      json.output = output.json ?? null;
      human.push("", ...(output.lines ?? []));
      if (view.spec.options.length) {
        human.push("", `More options: \`dh object ${view.spec.name} --help\``);
      }
      return { human, json };
    },
  }) as CommandSpec<never>;
}

/** `dh object`: lists the console's objects; its subcommands show one. */
export function objectCommand(): CommandSpec<never> {
  const views = registry();
  return defineCommand<ObjectOptions>({
    name: "object",
    description: "List the console's objects, or show one with a view.",
    options: [consoleOption()],
    commands: [
      detailCommand(views),
      ...views.all().map((v) => viewCommand(v, views)),
    ],
    unknownCommand: (name) => unknownViewError(name, views),
    async run(ctx, _args, opts) {
      const console = await openObjectConsole(
        ctx.store,
        opts.console,
        ctx.profileFlag,
        ctx.lifecycle,
      );
      const objects = console.objects.map((o) => ({
        name: o.name,
        type: o.type,
        views: views.viewNames(o.type),
      }));
      return {
        human: objects.map(
          (o) => `${o.name}:${o.views.length ? o.views.join(",") : o.type}`,
        ),
        json: objects,
      };
    },
  }) as CommandSpec<never>;
}
