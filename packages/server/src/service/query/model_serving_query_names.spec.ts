// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { queryNameAttributes } from "./model_serving";

describe("queryNameAttributes (the query span's names)", () => {
   it("names the query and source the request names", () => {
      expect(
         queryNameAttributes({ queryName: "by_month", sourceName: "orders" }),
      ).toEqual({
         "malloy.model.query.name": "by_month",
         "malloy.model.query.source": "orders",
      });
   });

   it("names a re-rooted view call as the caller made it", () => {
      expect(
         queryNameAttributes(
            { queryName: "copy_view", sourceName: "copy" },
            { live: Promise.resolve(undefined), source: "orders", view: "v" },
         ),
      ).toEqual({
         "malloy.model.query.name": "v",
         "malloy.model.query.source": "orders",
      });
   });

   it("sets nothing for an ad-hoc query", () => {
      expect(queryNameAttributes({})).toEqual({});
   });
});
