// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { decodeOwner, LEGACY_HOST, STANDALONE } from "./version_owner";

describe("a stored owner, read", () => {
   it("reads a row with no owner (written after a rollback) from host_owned", () => {
      expect(decodeOwner(null, true)).toEqual(LEGACY_HOST);
      expect(decodeOwner(null, false)).toEqual(STANDALONE);
   });

   it("reads host_owned set as a host's over a standalone owner: the release before adopts by host_owned alone", () => {
      expect(decodeOwner("standalone", true)).toEqual(LEGACY_HOST);
      expect(decodeOwner("standalone", false)).toEqual(STANDALONE);
   });

   it("keeps a host's id", () => {
      expect(decodeOwner("host:cp-1", true)).toEqual({
         kind: "host",
         hostId: "cp-1",
      });
   });
});
