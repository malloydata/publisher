// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   bootDomainServer,
   type DomainServer,
} from "../test_helpers/domain_harness";
import { MaterializationScheduler } from "./materialization/run/materialization_scheduler";
import type { MaterializationService } from "./materialization/run/materialization_service";

/**
 * `/status` reports the standalone scheduler: off, or its bounds and its
 * schedules counted by state. Counts only; the poll reads memory.
 */
let server: DomainServer;

beforeAll(async () => {
   server = await bootDomainServer([{ name: "dev", packages: ["a"] }]);
}, 60_000);

afterAll(async () => {
   await server?.close();
});

describe("/status materializationScheduler", () => {
   it("reads enabled: false, and nothing else, with no scheduler", async () => {
      const status = await server.store.getStatus();
      expect(status.materializationScheduler).toEqual({ enabled: false });
   });

   it("reads the attached scheduler's bounds and counts, the reference computation alike", async () => {
      const scheduler = new MaterializationScheduler(
         server.store,
         {} as MaterializationService,
         { tickIntervalMs: 30_000, maxRuns: 3 },
      );
      server.store.attachMaterializationScheduler(scheduler);
      const expected = {
         enabled: true,
         intervalMs: 30_000,
         maxRuns: 3,
         inFlight: 0,
         schedules: {
            armed: 0,
            due: 0,
            held: 0,
            stuck: 0,
            disarmed: 0,
            failing: 0,
         },
      };
      expect((await server.store.getStatus()).materializationScheduler).toEqual(
         expected,
      );
      expect(
         (await server.store.computeStatusFromListings())
            .materializationScheduler,
      ).toEqual(expected);
   });
});
