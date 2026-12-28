// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { LoadFinding } from "./binding_check";
import { decodeCheckState, encodeCheckState } from "./check_state";
import { type InputCheckState, type InputVerdict } from "./verdict";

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
});
