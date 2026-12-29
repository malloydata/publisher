// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { inputKey } from "../model/ir/column_reads";
import type { LoadFinding } from "./binding_check";
import { refusedToBuilds } from "./duckdb_release_reads";
import {
   awaitsCheck,
   coverVerdict,
   markRecorded,
   type InputVerdict,
} from "./verdict";

const json = { connectionName: "duckdb", handle: "data/a.json" };

const verdictOn = (
   i: typeof json,
   detail: Record<string, unknown>,
   code = "load-type-field-mismatch",
): InputVerdict => ({
   connectionName: i.connectionName,
   handle: i.handle,
   verdict: "refused",
   reason: "refused",
   findings: [
      { id: "f", code, severity: "error", detail } as unknown as LoadFinding,
   ],
   at: "",
});

const byKey = (...verdicts: InputVerdict[]) =>
   new Map(verdicts.map((v) => [inputKey("duckdb", v.handle), v]));

describe("the refusals no build may read past", () => {
   /** Refused only until a check has read it. */
   const held = verdictOn(json, {}, "load-check-incomplete");
   const key = inputKey("duckdb", json.handle);
   const refusedOf = (verdict: InputVerdict) => [
      ...refusedToBuilds(byKey(verdict)).values(),
   ];

   it("are every refusal this server reached", () => {
      for (const verdict of [
         held,
         verdictOn(json, { retypedByRelease: ["c"] }),
         verdictOn(json, { tableColumns: ["c"] }),
         verdictOn(json, {}, "load-table-missing"),
      ]) {
         expect(refusedOf(verdict)).toEqual([verdict]);
      }
   });

   it("leave out drift in an extract's target, which the run may be about to rebuild", () => {
      const onTarget = (verdict: InputVerdict) => [
         ...refusedToBuilds(byKey(verdict), new Set([key])).values(),
      ];
      expect(onTarget(verdictOn(json, {}, "load-type-field-missing"))).toEqual(
         [],
      );
      expect(onTarget(held)).toEqual([held]);
   });

   it("are this server's own, under a host's refusal of the same input", () => {
      const hosts = markRecorded(verdictOn(json, {}, "load-table-missing"));
      expect(refusedOf(hosts)).toEqual([]);
      const covering = coverVerdict(hosts, held);
      expect(awaitsCheck(covering)).toBe(false);
      expect(refusedOf(covering)).toEqual([held]);
   });
});
