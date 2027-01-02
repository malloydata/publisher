// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { sha256Hex } from "../../service/address/digest";
import { putContractLocation } from "../../test_helpers/contract_location";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type { CatalogDriver } from "../catalog_driver";
import type {
   NewVersion,
   ResourceRepository,
   VersionContractStore,
   WholeVersionContract,
} from "../DatabaseInterface";
import { createDuckDBRepository } from "./DuckDBRepository";
import { moveOldContracts } from "./VersionContractRepository";

const KEY = ["env-1", "sales", "1.0.0"] as const;
const WHERE = "environment_id = ? AND package_name = ? AND version_id = ?";
const AT = new Date("2026-12-25T10:00:00.000Z");
const FIRST: WholeVersionContract = {
   text: '{"a":1}',
   inputsHash: "inputs-1",
   capturedAt: AT,
};
const keptOf = ({ text, inputsHash, capturedAt }: WholeVersionContract) => {
   const file = `{"schema":${text}}`;
   return { file, hash: sha256Hex(file), inputsHash, capturedAt, named: false };
};
const KEPT = keptOf(FIRST);
const VERSION: NewVersion = {
   versionId: "1.0.0",
   environmentId: "env-1",
   packageName: "sales",
   dirName: "1.0.0",
   contentHash: "content-1",
   sourceLocation: "/src",
   manifestPath: null,
   description: "",
};

let db: CatalogDriver;
let close: () => Promise<void>;
let repo: ResourceRepository & Required<VersionContractStore>;

beforeEach(async () => {
   const catalog = await openSpecCatalog();
   ({ db } = catalog);
   close = () => catalog.close();
   repo = createDuckDBRepository(db) as typeof repo;
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('env-1', 'env', '/env', now(), now())",
   );
   await repo.createPackage({ environmentId: "env-1", name: "sales" });
});
afterEach(() => close());

const publish = (
   options: Parameters<ResourceRepository["commitPublish"]>[2] = {},
) => repo.commitPublish(VERSION, () => true, options);
const whole = () => repo.getWholeVersionContract(...KEY);
const keep = (contract: WholeVersionContract, contentHash = "content-1") =>
   repo.keepWholeVersionContract(...KEY, contentHash, contract);

/** What a release before 0.31.0 writes, and the open after it. */
const writtenBefore0310 = async (change: string) => {
   await db.run(`UPDATE version_contracts SET ${change} WHERE ${WHERE}`, [
      ...KEY,
   ]);
   await moveOldContracts(db);
};

describe("a version's whole contract", () => {
   it("is written with the version, and not in the old column", async () => {
      await publish({ wholeContract: FIRST });
      expect(await whole()).toEqual(KEPT);
      expect(
         await db.get("SELECT contract FROM version_contracts", []),
      ).toEqual({ contract: null });
      expect(await repo.getVersionContract(...KEY)).toEqual({
         contentHash: "content-1",
         contract: FIRST.text,
         contractLocation: null,
      });
   });

   it("is written once and never changed", async () => {
      await publish();
      expect(await whole()).toBeNull();
      expect(await keep(FIRST)).toEqual(KEPT);
      const second = { text: "{}", inputsHash: "inputs-2", capturedAt: null };
      expect(await keep(second)).toEqual(KEPT);
      expect(await whole()).toEqual(KEPT);
   });

   it("is left as it is by a capture of today's path and by a named location", async () => {
      await publish({ wholeContract: FIRST });
      await repo.putCapturedVersionContract(...KEY, {
         contentHash: "content-1",
         contract: "{}",
      });
      expect(await whole()).toEqual(KEPT);
      for (const location of ["/roots/c.json", null]) {
         await putContractLocation(db, KEY, location, "content-1");
         expect(await whole()).toEqual(KEPT);
         expect((await repo.getVersionContract(...KEY))?.contractLocation).toBe(
            location,
         );
      }
      const second = { text: "{}", inputsHash: "inputs-2", capturedAt: null };
      expect(await keep(second)).toEqual(KEPT);
   });

   it("is not written for a version that is gone or has other content", async () => {
      expect(await keep(FIRST)).toBeNull();
      await publish();
      expect(await keep(FIRST, "content-2")).toBeNull();
      expect(await repo.getVersionContract(...KEY)).toBeNull();
   });

   it("takes the place of a contract that is not whole", async () => {
      await publish({ capturedContract: { contract: '{ "b": 2 }' } });
      expect(await keep(FIRST)).toEqual(KEPT);
      expect(await whole()).toEqual(KEPT);
      expect((await repo.getVersionContract(...KEY))?.contract).toBe(
         FIRST.text,
      );
   });

   it("goes beside the location that a version has", async () => {
      await publish({ contractLocation: "/roots/c.json" });
      expect(await keep(FIRST)).toEqual(KEPT);
      expect(await repo.getVersionContract(...KEY)).toEqual({
         contentHash: "content-1",
         contract: null,
         contractLocation: "/roots/c.json",
      });
   });

   it("leaves what a capture asked for as it was given", async () => {
      const requests = () => repo.getCaptureRequests(...KEY);
      await publish({ captureRequests: "[1]" });
      expect(await requests()).toBe("[1]");
      expect(await whole()).toBeNull();
      // Today's writes to the row keep them, and give no whole contract.
      await putContractLocation(db, KEY, "/roots/c", "content-1");
      await repo.putCapturedVersionContract(...KEY, {
         contentHash: "content-1",
         contract: "{}",
      });
      expect(await requests()).toBe("[1]");
      expect(await whole()).toBeNull();
      await repo.putCaptureRequests(...KEY, "content-2", "[2]");
      expect(await requests()).toBe("[1]");
      // A 0.30.x server writes the row, so nothing of them counts.
      await writtenBefore0310(`contract = '{"c":3}'`);
      expect(await requests()).toBeNull();
      await repo.putCaptureRequests(...KEY, "content-1", "[3]");
      expect(await requests()).toBe("[3]");
      // The contract's own stay with it.
      const kept = await keep({ ...FIRST, requests: "[4]" });
      expect(kept).toEqual(KEPT);
      await repo.putCaptureRequests(...KEY, "content-1", "[5]");
      expect(await requests()).toBe("[4]");
      expect(await whole()).toEqual(KEPT);
   });

   it("leaves a file that the host named and that is not whole, until a capture completes it", async () => {
      await publish({ contractLocation: "/roots/c.json" });
      await repo.putCaptureRequests(...KEY, "content-1", "[1]");
      await db.run(
         `UPDATE version_contracts SET contract_file = 'host', contract_hash = 'h', contract_named = true WHERE ${WHERE}`,
         [...KEY],
      );
      const row = () =>
         db.get(
            `SELECT contract_file, contract_hash, contract_named, capture_requests FROM version_contracts WHERE ${WHERE}`,
            [...KEY],
         );
      await repo.putCaptureRequests(...KEY, "content-1", "[2]");
      expect(await row()).toEqual({
         contract_file: "host",
         contract_hash: "h",
         contract_named: true,
         capture_requests: "[2]",
      });
      expect(await whole()).toBeNull();
      expect(await keep(FIRST)).toEqual(KEPT);

      // Of before a stay on 0.30.x, nothing of it counts.
      await db.run(
         `UPDATE version_contracts SET contract_named = true, inputs_hash = NULL, contract_location = NULL WHERE ${WHERE}`,
         [...KEY],
      );
      await repo.putCaptureRequests(...KEY, "content-1", "[3]");
      expect(await row()).toMatchObject({
         contract_file: null,
         contract_named: null,
      });
   });

   it("is written only over the contract that it was made from", async () => {
      await publish();
      const mark = () => repo.getContractMark(...KEY);
      const keepOver = (over: string) =>
         repo.keepWholeVersionContract(...KEY, "content-1", FIRST, over);
      const requestsOver = (over: string) =>
         repo.putCaptureRequests(...KEY, "content-1", "[1]", over);
      const none = await mark();
      await putContractLocation(db, KEY, "/roots/c", "content-1");
      expect(await keepOver(none)).toBeNull();
      expect(await requestsOver(none)).toBe(false);
      expect(await whole()).toBeNull();
      expect(await repo.getCaptureRequests(...KEY)).toBeNull();

      const located = await mark();
      expect(await requestsOver(located)).toBe(true);
      const named = { file: "host", hash: "h", location: "/roots/c" };
      await repo.nameVersionContract(...KEY, "content-1", {
         ...named,
         inputsHash: null,
      });
      expect(await keepOver(located)).toBeNull();
      const over = await mark();
      expect(await requestsOver(over)).toBe(true);
      expect(await mark()).toBe(over);
      expect(await keepOver(over)).toEqual(KEPT);
   });

   it("does not bring back a contract that a 0.30.x server wrote over", async () => {
      await publish({ wholeContract: FIRST });
      await writtenBefore0310(`contract = '{"c":3}'`);
      await repo.putCaptureRequests(...KEY, "content-1", "[1]");
      expect(await whole()).toBeNull();
      expect((await repo.getVersionContract(...KEY))?.contract).toBe('{"c":3}');
   });

   it("may be the text a 0.30.x server captured, as it is", async () => {
      await publish({ capturedContract: { contract: '{ "b": 2 }' } });
      expect(await whole()).toBeNull();
      const old = { text: '{ "b": 2 }', inputsHash: "i", capturedAt: null };
      expect(await keep(old)).toEqual(keptOf(old));
   });

   it("leaves the location that the host named for the same content", async () => {
      await publish({ contractLocation: "/roots/c.json" });
      await keep(FIRST);
      expect(await whole()).toEqual(KEPT);
      expect((await repo.getVersionContract(...KEY))?.contractLocation).toBe(
         "/roots/c.json",
      );
   });

   for (const [what, change] of [
      ["the contract", "contract = 'other'"],
      ["the content", "content_hash = 'content-2'"],
      ["the location", "contract_location = '/roots/c.json'"],
   ]) {
      it(`does not count once 0.30.x changed ${what}`, async () => {
         await publish({ wholeContract: FIRST });
         await db.run(`UPDATE version_contracts SET ${change} WHERE ${WHERE}`, [
            ...KEY,
         ]);
         expect(await whole()).toBeNull();
      });
   }
});

describe("the inputs hash of a version that was made again", () => {
   const replace = (
      change: Parameters<typeof repo.replaceInputsHash>[4],
      contentHash = "content-1",
   ) => repo.replaceInputsHash(...KEY, contentHash, change);
   const READ = { from: KEPT, to: "inputs-2" };
   const rowNow = () =>
      db.get<Record<string, unknown>>(
         `SELECT * FROM version_contracts WHERE ${WHERE}`,
         [...KEY],
      );

   it("takes the place of the one that was read, and nothing else changes", async () => {
      await publish({ wholeContract: FIRST });
      const before = await rowNow();
      expect(await replace(READ)).toBe(true);
      expect(await rowNow()).toEqual({ ...before, inputs_hash: "inputs-2" });
      expect(await whole()).toEqual({ ...KEPT, inputsHash: "inputs-2" });
      // The one that was read is another now.
      expect(await replace({ ...READ, to: "inputs-3" })).toBe(false);
      expect((await whole())!.inputsHash).toBe("inputs-2");
   });

   it("leaves a contract that the host named meanwhile", async () => {
      await publish({ wholeContract: FIRST });
      const named = {
         file: '{"schema":{"b":2}}',
         hash: sha256Hex('{"schema":{"b":2}}'),
         location: "/roots/c.json",
         // Of the same schemas: the hash of the file tells the two apart.
         inputsHash: FIRST.inputsHash,
      };
      expect(await repo.nameVersionContract(...KEY, "content-1", named)).toBe(
         true,
      );
      const before = await rowNow();
      expect(await replace(READ)).toBe(false);
      expect(await rowNow()).toEqual(before);
   });

   it("is not written for a version that is gone or has other content", async () => {
      expect(await replace(READ)).toBe(false);
      await publish({ wholeContract: FIRST });
      expect(await replace(READ, "content-2")).toBe(false);
      expect(await whole()).toEqual(KEPT);
   });

   it("of a contract that is whole in part goes into its requests, unless a capture wrote meanwhile", async () => {
      await publish();
      const put = (requests: string) =>
         repo.putCaptureRequests(...KEY, "content-1", requests);
      const from = { requests: '{"part":1}' };
      expect(await put(from.requests)).toBe(true);
      const before = await rowNow();
      expect(await replace({ from, to: '{"part":2}' })).toBe(true);
      expect(await rowNow()).toEqual({
         ...before,
         capture_requests: '{"part":2}',
      });
      expect(await put('{"part":3}')).toBe(true);
      expect(
         await replace({ from: { requests: '{"part":2}' }, to: '{"part":4}' }),
      ).toBe(false);
      expect(await repo.getCaptureRequests(...KEY)).toBe('{"part":3}');
      await keep(FIRST);
      expect(await replace({ from, to: '{"part":4}' })).toBe(false);
      expect(await whole()).toEqual(KEPT);
   });
});
