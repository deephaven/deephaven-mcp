import { describe, expect, it } from "bun:test";
import { Adapter, adapterMembers } from "../../src/plugins/adapter.ts";
import * as table from "../../src/plugins/adapters/table.ts";
import * as widget from "../../src/plugins/adapters/widget.ts";

/** Members that sign in, create or read credentials, or share objects. */
const NEVER_EXPOSED = [
  "login",
  "relogin",
  "createAuthToken",
  "challengeResponse",
  "getChallengeNonce",
  "getRefreshToken",
  "shareObject",
  "getSharedObject",
];

const ADAPTERS = (
  [...Object.values(table), ...Object.values(widget)] as unknown[]
).filter(
  (v): v is typeof Adapter =>
    typeof v === "function" && v.prototype instanceof Adapter,
);

describe("sandbox-8: adapters", () => {
  it("finds the adapters", () => {
    expect(ADAPTERS.length).toBeGreaterThan(5);
  });

  for (const cls of ADAPTERS) {
    it(`${cls.typeName} exposes no member that's never exposed`, () => {
      const { methods, properties } = adapterMembers(cls);
      expect(
        [...methods, ...properties].filter((m) => NEVER_EXPOSED.includes(m)),
      ).toEqual([]);
    });
  }
});
