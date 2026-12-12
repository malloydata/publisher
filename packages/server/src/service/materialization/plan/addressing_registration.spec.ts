// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `plannedSources` registers each source it is given as keyed (its build
 * target) or unkeyable (why), and each registration replaces the last, so
 * `buildTargetOf` and `isUnkeyable` answer for the current one.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   buildTargetOf,
   forceUnkeyableForTests,
   isUnkeyable,
   plannedSources,
} from "./addressing";

const source = { name: "s", connectionName: "duckdb" } as never;
const target = { sources: [source] } as never;
const targets = {
   connections: [{ connectionName: "duckdb", targets: [target] }],
   unbuildable: [],
} as never;

afterEach(() => forceUnkeyableForTests(undefined));

describe("plannedSources registration", () => {
   it("forced unkeyable after a normal registration drops the old target", () => {
      plannedSources(targets);
      expect(isUnkeyable(source)).toBe(false);
      forceUnkeyableForTests(() => "forced");
      plannedSources(targets);
      expect(isUnkeyable(source)).toBe(true);
      expect(() => buildTargetOf(source)).toThrow(/forced/);
   });

   it("a normal registration after a forced one drops the old reason", () => {
      forceUnkeyableForTests(() => "forced");
      plannedSources(targets);
      forceUnkeyableForTests(undefined);
      plannedSources(targets);
      expect(isUnkeyable(source)).toBe(false);
      expect(buildTargetOf(source)).toBe(target);
   });
});
