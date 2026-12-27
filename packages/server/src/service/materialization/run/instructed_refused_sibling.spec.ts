// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// ms2data/service#7078: a base and its `extend` share one content address,
// and the eligibility gate decides per source. Every refusal on the address
// is reported with its own reason, in either run order, and logged as codes
// only.

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import {
   compiledWith,
   fakeSource,
} from "../../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../../test_helpers/settings_env";
import type {
   BuildInstruction,
   ManifestEntry,
   RefusedSource,
   SourceFailure,
} from "../domain/types";
import { failedRunManifestOf } from "./build_failure_class";
import { logger } from "../../../logger";
import { InstructedBuild } from "./instructed_build";
import { RunTelemetry, withRunTelemetry } from "./run_telemetry";
import { type BuildEnvironment } from "./build_upstreams";

const ADDRESS = "bshared7078";

let restore: () => void;
beforeEach(() => {
   restore = installSettings({ env: {} }).restore;
});
afterEach(() => restore());

function harness(
   order: string[][],
   opts: {
      /** The base is gated too, so both sources are refused. */
      baseGated?: boolean;
   } = {},
) {
   const connection = {} as unknown as MalloyConnection;
   const base = fakeSource({
      name: "base",
      sourceEntityId: ADDRESS,
      ...(opts.baseGated
         ? { sourceDef: { blockNotes: ["#(authorize) false"] } }
         : {}),
   });
   const ext = fakeSource({
      name: "ext",
      sourceEntityId: ADDRESS,
      sourceDef: { blockNotes: ["#(authorize) true"] },
   });
   const compiled = compiledWith(
      { base, ext },
      order,
      new Map([["duckdb", connection]]),
   );
   const built: string[] = [];
   const buildOneSource = sinon.fake(
      async ({
         persistSource: source,
         instruction,
      }: {
         persistSource: { name: string };
         instruction: BuildInstruction;
      }): Promise<ManifestEntry> => {
         built.push(source.name);
         return {
            sourceEntityId: ADDRESS,
            sourceName: source.name,
            physicalTableName: instruction.physicalTableName,
            materializedTableId: instruction.materializedTableId,
            connectionName: "duckdb",
            realization: "COPY",
         } as ManifestEntry;
      },
   );
   const build = new InstructedBuild({
      buildOneSource: buildOneSource as never,
      tableNotOwned: async () => undefined,
   });
   const environment = {
      getApiConnection: () => {
         throw new Error("unused");
      },
      getEnvironmentName: () => "env",
      getEnvironmentPath: () => "/tmp/env",
   } as unknown as BuildEnvironment;
   const run = () =>
      build.run({
         compiled,
         environment,
         instructions: [
            {
               sourceEntityId: ADDRESS,
               materializedTableId: "mt-shared",
               generation: 1,
               physicalTableName: "shared_v1",
               realization: "COPY",
            },
         ],
         seedEntries: {},
         signal: new AbortController().signal,
      });
   return { run, built };
}

/** The run's outcome, whether it returned or threw a run that built nothing. */
async function outcome(run: () => Promise<unknown>): Promise<{
   failures: Record<string, SourceFailure>;
   refusedSources: Record<string, RefusedSource>;
}> {
   try {
      const result = (await run()) as {
         failures: Record<string, SourceFailure>;
         refusedSources: Record<string, RefusedSource>;
      };
      return result;
   } catch (err) {
      const failed = failedRunManifestOf(err);
      if (!failed) throw err;
      return {
         failures: failed.failures,
         refusedSources: failed.refusedSources ?? {},
      };
   }
}

describe("every refused source on a shared address is reported with its own reason", () => {
   for (const [label, order] of [
      ["the base first", [["base"], ["ext"]]],
      ["the extension first", [["ext"], ["base"]]],
   ] as const) {
      it(`reports both of two refusals on an address nothing built, ${label}`, async () => {
         const { run, built } = harness(
            order.map((o) => [...o]),
            { baseGated: true },
         );
         const { failures, refusedSources } = await outcome(run);
         expect(built).toEqual([]);
         // One is the address's failure, in sourceID order; the other is
         // reported per source, never dropped.
         expect(failures[ADDRESS]).toMatchObject({
            sourceName: "base",
            refused: true,
         });
         expect(Object.values(refusedSources).map((r) => r.name)).toEqual([
            "ext",
         ]);
         expect(failures[ADDRESS].reason).toContain("'base'");
         expect(Object.values(refusedSources)[0].message).toContain("'ext'");
      });
   }
});

describe("materialization.build.refused", () => {
   it("logs the refusal with its run, source and reason code, and no prose", async () => {
      const { run } = harness([["base"], ["ext"]]);
      const warn = sinon.stub(logger, "warn");
      try {
         await withRunTelemetry(
            new RunTelemetry("run-7", "orchestrated", "pkg"),
            run,
         );
         const refused = warn
            .getCalls()
            .map((c) => c.args as unknown[])
            .filter((args) => args[0] === "materialization.build.refused");
         // The base, held back for sharing the address, and the
         // extension's own refusal.
         expect(refused.map((args) => args[1])).toEqual(
            ["base", "ext"].map((sourceName) => ({
               runId: "run-7",
               packageName: "pkg",
               sourceEntityId: ADDRESS,
               sourceName,
               kind: "persist",
               tier: "database",
               reason: "authorize",
            })),
         );
      } finally {
         warn.restore();
      }
   });
});
