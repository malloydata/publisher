// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks exact read: the SQL that writes every value the driver
 * hands over inexactly as its text.
 */

import { describe, expect, it } from "bun:test";
import { databricksExactSelect } from "./databricks_origin_read";

describe("the Databricks exact read", () => {
   it("writes every value the driver hands over inexactly as its text, under its own name", () => {
      expect(
         databricksExactSelect("SELECT * FROM main.s.t -- note", [
            { name: "id", originType: "int" },
            { name: "big", originType: "bigint" },
            { name: "amount", originType: "decimal(38,10)" },
            { name: "ratio", originType: "double" },
            { name: "f", originType: "float" },
            { name: "day", originType: "date" },
            { name: "at", originType: "timestamp" },
            { name: "wall", originType: "timestamp_ntz" },
            { name: "name", originType: "string collate UTF8_LCASE" },
            { name: "ok", originType: "boolean" },
         ]),
      ).toBe(
         [
            "SELECT __o.`id`, CAST(__o.`big` AS STRING) AS `big`, CAST(__o.`amount` AS STRING) AS `amount`, CAST(__o.`ratio` AS STRING) AS `ratio`, CAST(__o.`f` AS STRING) AS `f`, CAST(__o.`day` AS STRING) AS `day`, date_format(__o.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `at`, date_format(__o.`wall`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `wall`, __o.`name`, __o.`ok` FROM (",
            "SELECT * FROM main.s.t -- note",
            ") AS __o",
         ].join("\n"),
      );
   });

   it("reaches into arrays and structs, keeping a NULL struct NULL, and leaves exact ones alone", () => {
      expect(
         databricksExactSelect("SELECT 1", [
            { name: "tags", originType: "array<string>" },
            { name: "amounts", originType: "array<array<decimal(9,2)>>" },
            {
               name: "o",
               originType: "struct<id:int,`it's`:bigint,at:timestamp>",
            },
            { name: "plain", originType: "struct<a:int,b:string>" },
         ]),
      ).toBe(
         [
            "SELECT __o.`tags`, transform(__o.`amounts`, __x0 -> transform(__x0, __x1 -> CAST(__x1 AS STRING))) AS `amounts`, CASE WHEN __o.`o` IS NULL THEN NULL ELSE named_struct('id', __o.`o`.`id`, 'it\\'s', CAST(__o.`o`.`it's` AS STRING), 'at', date_format(__o.`o`.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS')) END AS `o`, __o.`plain` FROM (",
            "SELECT 1",
            ") AS __o",
         ].join("\n"),
      );
   });
});
