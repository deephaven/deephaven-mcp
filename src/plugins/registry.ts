import type { ViewSpec } from "@deephaven/cli-plugin/spec";

/** A plugin as the registry knows it: its views now, its module when one runs. */
export interface RegisteredPlugin {
  /** The package name, used in messages. */
  name: string;
  builtin: boolean;
  views: ViewSpec[];
  module(): Promise<string>;
}

export interface RegisteredView {
  plugin: RegisteredPlugin;
  spec: ViewSpec;
}

/** The views `dh object` can run, by name and by object type. */
export class ViewRegistry {
  readonly #views = new Map<string, RegisteredView>();

  constructor(plugins: RegisteredPlugin[]) {
    for (const plugin of plugins) {
      for (const spec of plugin.views) {
        this.#views.set(spec.name, { plugin, spec });
      }
    }
  }

  /** Every view, built-ins first, then by name. */
  all(): RegisteredView[] {
    return [...this.#views.values()].sort(byPriority);
  }

  get(name: string): RegisteredView | undefined {
    return this.#views.get(name);
  }

  /** The views that show `type`, built-ins first, then by name. */
  forType(type: string): RegisteredView[] {
    return this.all().filter((v) => v.spec.types.includes(type));
  }

  /** The names of the views that show `type`, in {@link forType}'s order. */
  viewNames(type: string): string[] {
    return this.forType(type).map((v) => v.spec.name);
  }
}

function byPriority(a: RegisteredView, b: RegisteredView): number {
  if (a.plugin.builtin !== b.plugin.builtin) return a.plugin.builtin ? -1 : 1;
  return a.spec.name.localeCompare(b.spec.name);
}
