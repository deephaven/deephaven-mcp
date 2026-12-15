import { join } from "node:path";
import type { Plugin } from "@deephaven/cli-plugin";
import { type ViewSpec, viewSpecs } from "@deephaven/cli-plugin/spec";

/** A built-in plugin: its views now, its module when a view runs. */
export interface BuiltinPlugin {
  name: string;
  views: ViewSpec[];
  module(): Promise<string>;
}

/** What scripts/build.ts bakes in for each built-in. */
export interface BakedPlugin {
  name: string;
  views: ViewSpec[];
  module: string;
}

/** Built-in plugins, by name, in the order `dh` lists them. */
export const BUILTIN_NAMES = ["table"] as const;

// Baked in by scripts/build.ts (`bun build --define`): JSON of
// `BakedPlugin[]`. Undefined when run from source.
declare const DH_BUILD_PLUGINS: string | undefined;

/** Where each built-in's source is, from the repo root. */
export function builtinEntry(name: string): string {
  return join(import.meta.dir, "builtin", name, "index.ts");
}

let builtins: BuiltinPlugin[] | undefined;

/** The built-in plugins. */
export function builtinPlugins(): BuiltinPlugin[] {
  builtins ??=
    typeof DH_BUILD_PLUGINS !== "undefined"
      ? baked(DH_BUILD_PLUGINS)
      : fromSource();
  return builtins;
}

function baked(json: string): BuiltinPlugin[] {
  const built = JSON.parse(json) as BakedPlugin[];
  return built.map(({ name, views, module }) => ({
    name,
    views,
    module: () => Promise.resolve(module),
  }));
}

/**
 * From source, each definition is imported for its spec, and the module is
 * bundled only when a view runs, so commands that only need specs stay fast.
 */
function fromSource(): BuiltinPlugin[] {
  return BUILTIN_NAMES.map((name) => {
    const entry = builtinEntry(name);
    // Synchronous, so the command tree can be built from it.
    const plugin = require(entry).default as Plugin;
    let module: Promise<string> | undefined;
    return {
      name,
      views: viewSpecs(plugin),
      module: () => {
        module ??= bundle(entry);
        return module;
      },
    };
  });
}

async function bundle(entry: string): Promise<string> {
  // A computed path, so compiled builds don't bundle esbuild.
  const build = join(import.meta.dir, "../../packages/cli-plugin/src/build.ts");
  const { bundleModule } = (await import(build)) as {
    bundleModule(entry: string): Promise<string>;
  };
  return await bundleModule(entry);
}
