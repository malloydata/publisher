// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isNameOnly } from "./credential_auth";

describe("isNameOnly", () => {
   it("is a client id, and a username only beside a password", () => {
      expect(isNameOnly("clientId", { clientId: "x" })).toBe(true);
      expect(isNameOnly("username", { username: "x", password: "y" })).toBe(
         true,
      );
      expect(isNameOnly("username", { username: "x", password: "" })).toBe(
         false,
      );
      expect(isNameOnly("username", { username: "x" })).toBe(false);
      expect(isNameOnly("token", { token: "x" })).toBe(false);
   });
});
