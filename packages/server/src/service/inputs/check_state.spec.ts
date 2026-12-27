// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { LoadFinding } from "./binding_check";
import {
   contractIdentity,
   decodeCheckState,
   encodeCheckState,
   ownVerdictOf,
} from "./check_state";
import type { VersionContract } from "./contract";
import {
   coverVerdict,
   markRecorded,
   type InputCheckState,
   type InputVerdict,
} from "./verdict";

const finding: LoadFinding = {
   id: "0123456789abcdef",
   scope: "source",
   cause: "origin",
   code: "load-table-missing",
   severity: "error",
   message: "gone",
   why: "",
   phase: "load",
   detectedAt: "2026-01-01T00:00:00.000Z",
};

const refused: InputVerdict = {
   connectionName: "duckdb",
   handle: "t",
   verdict: "refused",
   reason: "refused",
   findings: [finding],
   at: "2026-01-01T00:00:00.000Z",
};

const state: InputCheckState = {
   checkedAt: "2026-01-01T00:00:00.000Z",
   contract: "sha",
   findings: [finding],
   checked: ["k"],
   read: ["k"],
   verdicts: [refused],
   extracts: {
      a__x1: [{ code: "extract-type-unmapped", message: "m" }],
      b__x2: [],
   },
};

describe("a version's last check, as the store keeps it", () => {
   it("reads back as it was written", () => {
      expect(decodeCheckState(encodeCheckState(state))).toEqual(state);
      const {
         contract: _c,
         checked: _k,
         read: _r,
         verdicts: _v,
         ...bare
      } = state;
      expect(decodeCheckState(encodeCheckState(bare))).toEqual(bare);
   });

   it("is no check at all when it is damaged or in another release's format", () => {
      for (const text of [
         "",
         "null",
         "{",
         JSON.stringify({ ...state, format: 2 }),
         JSON.stringify({ ...state, format: 1, findings: undefined }),
         JSON.stringify({ ...state, format: 1, extracts: null }),
         JSON.stringify({ ...state, format: 1, verdicts: {} }),
      ]) {
         expect(decodeCheckState(text)).toBeUndefined();
      }
   });

   it("holds no refusal a host's record set, and keeps this server's own beneath one", () => {
      const hosts = markRecorded({
         ...refused,
         findings: [{ ...finding, id: "host" }],
      });
      expect(ownVerdictOf(coverVerdict(hosts, undefined))).toMatchObject({
         verdict: "bound",
         findings: [],
      });
      expect(ownVerdictOf(coverVerdict(hosts, refused))).toEqual(refused);
   });
});

describe("the contract a check was made against", () => {
   const contract: VersionContract = {
      formatVersion: 1,
      capturedAt: "2026-01-01T00:00:00.000Z",
      inputs: [
         {
            connectionName: "duckdb",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: "id", type: "number" }],
         },
      ],
   };

   it("is the same one once a load adds the native types a capture lacked", () => {
      const completed: VersionContract = {
         ...contract,
         capturedAt: "2026-02-01T00:00:00.000Z",
         inputs: [
            {
               ...contract.inputs[0],
               columns: [{ name: "id", type: "number", nativeType: "BIGINT" }],
            },
         ],
      };
      expect(contractIdentity(completed)).toBe(contractIdentity(contract));
   });

   it("is another one when a column's type differs", () => {
      const other: VersionContract = {
         ...contract,
         inputs: [
            {
               ...contract.inputs[0],
               columns: [{ name: "id", type: "string" }],
            },
         ],
      };
      expect(contractIdentity(other)).not.toBe(contractIdentity(contract));
   });
});
