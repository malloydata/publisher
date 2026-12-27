// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { decodeOwner, STANDALONE } from "./version_owner";

describe("a stored owner, read from versions.owner alone (#2852)", () => {
   it("reads standalone as standalone, and a row with no owner too (owner_and_run_columns gave every row one)", () => {
      expect(decodeOwner("standalone")).toEqual(STANDALONE);
      expect(decodeOwner(null)).toEqual(STANDALONE);
      expect(decodeOwner(undefined)).toEqual(STANDALONE);
   });

   it("keeps a host's id", () => {
      expect(decodeOwner("host:cp-1")).toEqual({
         kind: "host",
         hostId: "cp-1",
      });
   });

   it("reads a form it cannot read as a host's, which never binds this server's run store", () => {
      expect(decodeOwner("tenant:7")).toEqual({
         kind: "host",
         hostId: "tenant:7",
      });
   });
});
