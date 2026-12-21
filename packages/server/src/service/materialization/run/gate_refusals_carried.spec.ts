// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { createMocks } from "../../../test_helpers/materialization_service_harness";

/**
 * The gate's carry-forward (D8): a source the build gate refused keeps its
 * previous entry in the run's manifest, so it never drops to live. Driven on
 * the service's own step, with its collaborators faked, so an extract's
 * refusal and a host's run on a worker with no history are both covered
 * without a warehouse or a storage destination.
 */

type Carry = (
   run: unknown,
   target: unknown,
   derived: unknown,
   built: unknown,
) => Promise<{ entries: Record<string, { physicalTableName?: string }> }>;

const EXTRACT = "ext-address";
const previous = {
   sourceEntityId: EXTRACT,
   physicalTableName: "orders_g1",
   extract: { generation: 1 },
};
const refused = {
   sourceEntityId: EXTRACT,
   sourceName: "orders_extract",
   code: "tests_failed",
   reason: "The build of orders_extract failed its test",
};

describe("the gate's carry-forward", () => {
   const mocks = createMocks();
   afterEach(() => mocks.sandbox.restore());

   const carry = (
      history: Record<string, unknown>,
      opts: { orchestrated: boolean; serving?: unknown[] },
   ) => {
      const service = mocks.service as unknown as {
         committer: {
            mostRecentEntries: () => Promise<Record<string, unknown>>;
            boundManifestEntries: () => Promise<undefined>;
         };
         withGateRefusalsCarried: Carry;
      };
      service.committer.mostRecentEntries = async () => history;
      service.committer.boundManifestEntries = async () => undefined;
      return service.withGateRefusalsCarried.call(
         service,
         { id: "run-2", packageName: "p", orchestrated: opts.orchestrated },
         {
            environmentId: "env-1",
            environment: {},
            reader: {},
            pkg: {
               boundTables: () => ({
                  boundDatabaseEntries: () => ({}),
                  boundExtractEntries: () => opts.serving ?? [],
               }),
            },
         },
         { carried: {} },
         { entries: {}, failures: { [EXTRACT]: refused } },
      );
   };

   it("keeps a refused extract's previous generation from this worker's history", async () => {
      const out = await carry({ [EXTRACT]: previous }, { orchestrated: false });
      expect(out.entries[EXTRACT]).toMatchObject({
         physicalTableName: "orders_g1",
      });
   });

   it("keeps the generation the package serves on a host's run with no local history", async () => {
      const out = await carry({}, { orchestrated: true, serving: [previous] });
      expect(out.entries[EXTRACT]).toMatchObject({
         physicalTableName: "orders_g1",
      });
   });

   it("has nothing to carry for a source with no previous entry anywhere", async () => {
      const out = await carry({}, { orchestrated: true });
      expect(out.entries[EXTRACT]).toBeUndefined();
   });

   it("reads the previous entries once per run, for the walk's extracts and the carry alike", async () => {
      const service = mocks.service as unknown as {
         committer: {
            mostRecentEntries: () => Promise<Record<string, unknown>>;
            boundManifestEntries: () => Promise<undefined>;
         };
         gatePrevious: (
            run: unknown,
            target: unknown,
         ) => Promise<(address: string) => unknown>;
      };
      let reads = 0;
      service.committer.mostRecentEntries = async () => {
         reads++;
         return { [EXTRACT]: previous };
      };
      service.committer.boundManifestEntries = async () => undefined;
      const run = { id: "run-3", packageName: "p", orchestrated: false };
      const target = {
         environmentId: "env-1",
         reader: {},
         pkg: {
            boundTables: () => ({
               boundDatabaseEntries: () => ({}),
               boundExtractEntries: () => [],
            }),
         },
      };
      const first = await service.gatePrevious.call(service, run, target);
      const second = await service.gatePrevious.call(service, run, target);
      expect(reads).toBe(1);
      expect(first(EXTRACT)).toMatchObject({ physicalTableName: "orders_g1" });
      expect(second("other-address")).toBeUndefined();
      // Another run reads its own.
      await service.gatePrevious.call(service, { ...run, id: "run-4" }, target);
      expect(reads).toBe(2);
   });
});
