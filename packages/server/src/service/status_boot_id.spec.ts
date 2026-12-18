// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { PROCESS_BOOT_ID } from "../boot_id";
import {
   createRunLeasePolicy,
   ownerOf,
   parseOwner,
} from "../storage/duckdb/run_lease";
import {
   bootDomainServer,
   type DomainServer,
} from "../test_helpers/domain_harness";

/**
 * `/status` names the process's boot, so a host can tell a restarted worker
 * from a live one: one UUID per process, the same one a run lease's owner
 * carries, and unchanged by anything short of the process exiting.
 */
let server: DomainServer;

beforeAll(async () => {
   server = await bootDomainServer([{ name: "dev", packages: ["a"] }]);
}, 60_000);

afterAll(async () => {
   await server?.close();
});

describe("/status bootId", () => {
   it("is a UUID, the process's boot id", async () => {
      const status = await server.store.getStatus();
      expect(status.bootId).toMatch(
         /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
      );
      expect(status.bootId).toBe(PROCESS_BOOT_ID);
   });

   it("is the boot id a run lease's owner names", async () => {
      const status = await server.store.getStatus();
      const owner = parseOwner(ownerOf(createRunLeasePolicy()));
      expect(owner?.bootId).toBe(status.bootId!);
   });

   it("holds across reads and an in-process store restart", async () => {
      const before = (await server.store.getStatus()).bootId;
      await server.restart();
      expect((await server.store.getStatus()).bootId).toBe(before!);
   }, 60_000);
});
