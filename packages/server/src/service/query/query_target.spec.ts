// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { InvalidQueryRequestError } from "../../errors";
import { isAdHocRequest, queryTargetOf } from "./query_target";

describe("queryTargetOf", () => {
   it("reads ad-hoc text, a view and a named query", () => {
      expect(queryTargetOf({ query: "run: s -> v" })).toEqual({
         kind: "adhoc",
         query: "run: s -> v",
      });
      expect(queryTargetOf({ sourceName: "s", queryName: "v" })).toEqual({
         kind: "view",
         sourceName: "s",
         queryName: "v",
      });
      expect(queryTargetOf({ queryName: "q" })).toEqual({
         kind: "named_query",
         queryName: "q",
      });
   });

   it("refuses a name sent beside ad-hoc text, naming it", () => {
      for (const [request, named] of [
         [{ query: "run: s -> v", sourceName: "s" }, "`sourceName`"],
         [{ query: "run: s -> v", queryName: "v" }, "`queryName`"],
         [
            { query: "run: s -> v", sourceName: "s", queryName: "v" },
            "`sourceName` and `queryName`",
         ],
      ] as const) {
         expect(() => queryTargetOf(request)).toThrow(
            new InvalidQueryRequestError(
               `${named} cannot be sent with \`query\`: ad-hoc Malloy text names its own source and view. Send \`query\` alone, or \`queryName\` (with \`sourceName\` for a view) without \`query\`.`,
            ),
         );
      }
   });

   it("refuses a request that names nothing to run", () => {
      expect(() => queryTargetOf({})).toThrow(InvalidQueryRequestError);
      expect(() => queryTargetOf({ sourceName: "s" })).toThrow(
         "`sourceName` needs a `queryName`",
      );
   });

   it("calls only a well-formed text request ad hoc", () => {
      expect(isAdHocRequest({ query: "run: s -> v" })).toBe(true);
      expect(isAdHocRequest({ query: "run: s -> v", sourceName: "s" })).toBe(
         false,
      );
      expect(isAdHocRequest({ sourceName: "s", queryName: "v" })).toBe(false);
   });
});
