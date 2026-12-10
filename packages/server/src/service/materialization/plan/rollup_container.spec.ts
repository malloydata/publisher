// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { isPlainNamePath, tableNameProblem } from "../domain/table_name";
import { nameContainer, readRollupContainer } from "./rollup_container";

describe("one container rule for every stored mechanism", () => {
   const ACCEPTED = [
      "analytics",
      "my-proj.analytics",
      "2024_data",
      "proj.2024_data",
      "_staging",
   ];
   const REFUSED = ["", "a..b", "bad$name", "a b", "a;b", "`a`", '"a"'];

   it.each(ACCEPTED)("accepts the container %p on every route", (c) => {
      expect(isPlainNamePath(c)).toBe(true);
      expect(nameContainer(`${c}.orders`)).toBe(c);
      expect(
         readRollupContainer({ namespace: c, grain: ["category"] }),
      ).toEqual({
         retiredKey: `has namespace="${c}", which is retired: write name="${c}.by_category" in its place. A name= leaf cannot spell the readable name namespace= gave the table, so the table is renamed and rebuilt once under the new name, and an auto-run reclaims the old one under the rename rule (docs/materialization.md#the-rename-rule): never after a host-instructed run, nor while another run names it`,
      });
      expect(readRollupContainer({ name: `${c}.orders` })).toEqual({
         container: c,
         prefix: "orders",
      });
      expect(tableNameProblem(`${c}.orders`)).toBeUndefined();
   });

   it.each(REFUSED.filter((c) => c !== ""))(
      "refuses the container %p on every route",
      (c) => {
         expect(isPlainNamePath(c)).toBe(false);
         expect(nameContainer(`${c}.orders`)).toBeUndefined();
         expect(readRollupContainer({ namespace: c })).toHaveProperty(
            "retiredKey",
         );
         expect(readRollupContainer({ name: `${c}.orders` })).toHaveProperty(
            "invalid",
         );
         expect(tableNameProblem(`${c}.orders`)).toBeDefined();
      },
   );

   it("lets a rollup container start with a digit, as #(materialize) does", () => {
      expect(readRollupContainer({ name: "2024_q1.orders" })).toEqual({
         container: "2024_q1",
         prefix: "orders",
      });
   });

   it("lets a rollup container start with a hyphen, as #(materialize)'s name= already could", () => {
      expect(tableNameProblem("-proj.analytics.orders")).toBeUndefined();
      expect(readRollupContainer({ name: "-proj.analytics.orders" })).toEqual({
         container: "-proj.analytics",
         prefix: "orders",
      });
   });

   it("lends a base table's digit-led container to the rollups that inherit it", () => {
      // rollup_base.ts reads a base's container through nameContainer.
      expect(nameContainer("2024_q1.orders")).toBe("2024_q1");
      expect(nameContainer("stage$1.orders")).toBeUndefined();
   });

   it("refuses `$` in a rollup container, as #(materialize) does", () => {
      expect(readRollupContainer({ namespace: "stage$1" })).toEqual({
         retiredKey:
            'has namespace="stage$1", which is retired: write name="<schema>.<table>" in its place, its schema or dataset the one to create the table in',
      });
      expect(readRollupContainer({ name: "stage$1.orders" })).toHaveProperty(
         "invalid",
      );
   });

   it("keeps the two leaf rules apart: an exact table name vs a readable prefix", () => {
      // An exact name may start with a digit; a rollup's leaf starts the
      // readable name, where a leading digit would be rewritten.
      expect(tableNameProblem("analytics.2024_orders")).toBeUndefined();
      expect(
         readRollupContainer({ name: "analytics.2024_orders" }),
      ).toHaveProperty("invalid");
   });
});
