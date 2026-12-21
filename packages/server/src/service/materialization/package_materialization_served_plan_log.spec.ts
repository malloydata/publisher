// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The index reaches read the served build plan, and fall back to the
// persist plan alone when it cannot be read. While the extract plan is
// still being made that is expected and silent; any other failure warns,
// with its text masked as every log line's is.
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { BuildPlanRefreshingError } from "../../errors";
import { logger } from "../../logger";
import { PackageMaterialization } from "./package_materialization";

const MESSAGE =
   "The served build plan could not be read; indexes are read against the persist plan alone";
const PERSIST = { sources: {} };

const restores: { mockRestore(): void }[] = [];
afterEach(() => {
   for (const r of restores.splice(0)) r.mockRestore();
});

function servedOrPersistPlan(thrown: unknown): unknown {
   const self = {
      plan: {
         buildPlan: PERSIST,
         servedBuildPlan: () => {
            throw thrown;
         },
      },
      owner: {
         packageName: () => "pkg",
         versionId: () => "1.0.0",
      },
   };
   const method = (
      PackageMaterialization.prototype as unknown as {
         servedOrPersistPlan: () => unknown;
      }
   ).servedOrPersistPlan;
   return method.call(self);
}

function warnings() {
   const warn = spyOn(logger, "warn").mockImplementation(() => logger);
   restores.push(warn);
   return () =>
      (warn.mock.calls as unknown as [string, Record<string, unknown>][])
         .filter(([message]) => message === MESSAGE)
         .map(([, fields]) => fields);
}

describe("the served build plan read for index reaches", () => {
   it("warns, masked, and falls back to the persist plan for a fault", () => {
      const logged = warnings();
      const fault = Object.assign(
         new TypeError(
            "cannot plan over postgres://admin:hunter2-plan-secret@db:5432/x",
         ),
         { code: "E_PLAN" },
      );
      expect(servedOrPersistPlan(fault)).toBe(PERSIST);
      const lines = logged();
      expect(lines).toHaveLength(1);
      expect(lines[0]).toMatchObject({
         packageName: "pkg",
         versionId: "1.0.0",
         name: "TypeError",
         code: "E_PLAN",
      });
      expect(String(lines[0].message)).toContain("cannot plan over");
      expect(String(lines[0].message)).not.toContain("hunter2-plan-secret");
   });

   it("falls back silently while the extract plan is still being made", () => {
      const logged = warnings();
      expect(
         servedOrPersistPlan(new BuildPlanRefreshingError("still planning")),
      ).toBe(PERSIST);
      expect(logged()).toEqual([]);
   });
});
