import {
  parseCount,
  shapeCollection,
} from "../../actions/collection/shaping.ts";
import { detailPq, listPqs, selectPq } from "../../actions/pq/discovery.ts";
import {
  PQ_DETAIL_FIELDS,
  PQ_FIELDS,
  PQ_LIST_FIELDS,
} from "../../actions/pq/fields.ts";
import { collectionTable, detailLines } from "../../cli/collection.ts";
import { defineCommand } from "../../cli/command.ts";
import { err } from "../../output.ts";
import { collectionOptions, fieldOption, type ListOptions } from "./options.ts";

/** Report any field paths the collection could not match. */
function warn(fields: string[] | undefined): void {
  if (fields?.length) err(`Warning: unmatched fields: ${fields.join(", ")}`);
}

const use = defineCommand({
  name: "use",
  description: "Select a persistent query for this profile.",
  args: [{ name: "<pq>", description: "Exact name or decimal serial." }],
  async run(ctx, [target]) {
    await selectPq(ctx.store, ctx.profileFlag, target ?? "", ctx.lifecycle);
    return { human: "", json: null, empty: true };
  },
});

const detail = defineCommand<{ fields?: string }>({
  name: "detail",
  description:
    "Show PQ configuration and state. Output and agent transcripts may expose secrets in scripts, environment variables, and JVM arguments.",
  args: [
    {
      name: "[pq]",
      description: "Exact name or decimal serial; defaults to selected PQ.",
    },
  ],
  options: [
    fieldOption(
      "Select comma-separated fields (default: all; serial and name are always included).",
    ),
  ],
  async run(ctx, [target], options) {
    const chosen =
      options.fields === undefined
        ? PQ_DETAIL_FIELDS.join(",")
        : `${options.fields},serial,name`;
    shapeCollection([], PQ_FIELDS, PQ_DETAIL_FIELDS, {
      fields: chosen,
    });
    const includeScriptCode = chosen
      .split(",")
      .some((field) => field.trim() === "scriptCode");
    const query = await detailPq(
      ctx.store,
      ctx.profileFlag,
      target,
      ctx.lifecycle,
      includeScriptCode,
    );
    const shaped = shapeCollection([query], PQ_FIELDS, PQ_DETAIL_FIELDS, {
      fields: chosen,
    });
    warn(shaped.result.unmatched_fields);
    const item = shaped.result.items[0] ?? {};
    if (shaped.result.unmatched_fields)
      item.unmatched_fields = shaped.result.unmatched_fields;
    return { human: () => detailLines(item), json: item };
  },
});

export const pq = defineCommand<ListOptions>({
  name: "pq",
  description:
    "List and select Enterprise persistent queries. Select fields from the PQ field reference; filter/sort fields are listed below.",
  commands: [detail, use],
  options: collectionOptions(),
  async run(ctx, _args, options) {
    // Validate arguments before making a network request.
    shapeCollection([], PQ_FIELDS, PQ_LIST_FIELDS, options);
    const truncate =
      options.truncate === undefined
        ? undefined
        : parseCount(options.truncate, "--truncate", true);
    const { shaped, selectedIndex } = await listPqs(
      ctx.store,
      ctx.profileFlag,
      ctx.lifecycle,
      options,
    );
    warn(shaped.result.unmatched_fields);
    return {
      human: () =>
        collectionTable(
          shaped,
          selectedIndex,
          "PQs",
          truncate,
          process.stdout.isTTY ? process.stdout.columns : undefined,
        ),
      json: { ...shaped.result, selected_index: selectedIndex },
    };
  },
});
