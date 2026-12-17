// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a load job keeps of its upstream readings (noteJobReadings): a
// capture's reading waits, unrecorded, for a plan to record it, with the
// digest of the connection it was read on; a stale one never does.
import { describe, expect, it } from "bun:test";
import { upstreamTableKey } from "../service/materialization/domain/upstream_schemas";
import { noteJobReadings } from "./package_load_pool";

const table = { connectionName: "wh", table: "s.t" };
const key = upstreamTableKey(table);
const columns = { columns: [{ name: "n", nativeType: "INTEGER" }] };

describe("a job's capture readings", () => {
   it("keeps a capture's reading unrecorded, with its connection's digest", () => {
      const state: Parameters<typeof noteJobReadings>[0] = {};
      noteJobReadings(
         state,
         { [key]: columns },
         {
            failures: new Map(),
            digestsRead: new Map([["wh", "digest-a"]]),
            tables: [table],
            fresh: false,
            current: true,
         },
      );
      expect([...(state.unrecordedReadings ?? [])]).toEqual([key]);
      expect(state.unrecordedDigests?.get(key)).toBe("digest-a");
   });

   it("never keeps a stale reading (a failed read answered from the last columns) as unrecorded", () => {
      const state: Parameters<typeof noteJobReadings>[0] = {};
      noteJobReadings(
         state,
         { [key]: columns },
         {
            failures: new Map([[key, { transient: true }]]),
            digestsRead: new Map([["wh", "digest-a"]]),
            tables: [table],
            fresh: false,
            current: true,
         },
      );
      expect([...(state.upstreamStale ?? [])]).toEqual([key]);
      expect(state.unrecordedReadings?.has(key) ?? false).toBe(false);
   });
});
