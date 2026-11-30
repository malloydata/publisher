// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { parseRetrievalConfig } from "./config";

describe("the retrieval block's shape", () => {
   it("is unset when absent", () => {
      expect(parseRetrievalConfig(undefined)).toBeUndefined();
      expect(parseRetrievalConfig({})).toEqual({});
   });

   it("names a key it does not know, and lists only the live ones", () => {
      expect(() =>
         parseRetrievalConfig({ embeding: { provider: "openai" } }),
      ).toThrow(
         "Invalid retrieval: unknown key 'embeding'. Valid keys: llm, embedding, dimensionValues.",
      );
   });

   it("rejects a retrieval block that is not an object", () => {
      expect(() => parseRetrievalConfig("on")).toThrow(
         'Invalid retrieval: expected an object, got "on".',
      );
   });
});
