// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { PackageManifestError } from "../../errors";
import { annotationNearMisses } from "./annotation_near_miss";
import { QUERY_METADATA_INVALID_CODE } from "../materialization/domain/query_metadata_group";
import {
   assertQueryMetadataStrings,
   materializationWithQueryMetadata,
} from "../core/package_manifest";

/**
 * Query metadata holds strings on every layer: a `## query_metadata` or
 * `#@ query_metadata` value written as a number, a boolean or a date fails
 * the load as `query-metadata-invalid`, the code `#(materialize)`,
 * `#(extract)` and publisher.json use, with a rewrite that quotes the value
 * exactly as written.
 */
describe("a model's or a source's query_metadata that is not a string", () => {
   const findings = (text: string, placement: "model" | "source") =>
      annotationNearMisses([{ text, placement, subject: "s" }])
         .filter((f) => f.code === QUERY_METADATA_INVALID_CODE)
         .map((f) => [f.outcome, f.message, f.rewrite]);

   it("fails the load, quoting the value exactly as written", () => {
      for (const [text, placement, property, rewritten] of [
         ["## query_metadata.cost_center=0042", "model", "cost_center", "0042"],
         [
            "## query_metadata.account=12345678901234567890",
            "model",
            "account",
            "12345678901234567890",
         ],
         ["#@ query_metadata.billable=@true", "source", "billable", "true"],
         [
            "## query_metadata.since=@2024-01-01",
            "model",
            "since",
            "@2024-01-01",
         ],
         ["#@ query_metadata.ratio=1.50", "source", "ratio", "1.50"],
      ] as const) {
         expect([text, findings(text, placement)]).toEqual([
            text,
            [
               [
                  "malformed",
                  `\`query_metadata.${property}\` must be a plain name with a string value`,
                  `write \`query_metadata.${property}=${JSON.stringify(rewritten)}\``,
               ],
            ],
         ]);
      }
   });

   it("fails the load for a name that is not plain, a nested name or a list", () => {
      for (const [text, placement, property, rewrite] of [
         [
            '## query_metadata.`cost-center`="a"',
            "model",
            "cost-center",
            "rename it to a plain name: a letter or underscore, then letters, digits and underscores",
         ],
         [
            '#@ query_metadata.`1abc`="a"',
            "source",
            "1abc",
            "rename it to a plain name: a letter or underscore, then letters, digits and underscores",
         ],
         [
            '## query_metadata.a.b="x"',
            "model",
            "a",
            "rename it to a plain name: a letter or underscore, then letters, digits and underscores",
         ],
         [
            '#@ query_metadata.teams=["a", "b"]',
            "source",
            "teams",
            "write one string value",
         ],
      ] as const) {
         expect([text, findings(text, placement)]).toEqual([
            text,
            [
               [
                  "malformed",
                  `\`query_metadata.${property}\` must be a plain name with a string value`,
                  rewrite,
               ],
            ],
         ]);
      }
   });

   it("loads a quoted value or a bare word", () => {
      expect(
         findings(
            '## query_metadata.cost_center="0042" query_metadata.tier=gold',
            "model",
         ),
      ).toEqual([]);
      expect(findings('#@ query_metadata.team="growth"', "source")).toEqual([]);
   });
});

describe("publisher.json queryMetadata that is not a string", () => {
   it("fails the load as query-metadata-invalid, naming the home written", () => {
      for (const [raw, home, label] of [
         [{ cost_center: 42 }, "root", "queryMetadata"],
         [{ billable: true }, "envelope", "materialization.queryMetadata"],
      ] as const) {
         let thrown: unknown;
         try {
            assertQueryMetadataStrings(raw, home);
         } catch (error) {
            thrown = error;
         }
         expect(thrown).toBeInstanceOf(PackageManifestError);
         const property = Object.keys(raw)[0];
         expect((thrown as Error).message).toBe(
            `${label} in publisher.json: \`query_metadata.${property}\` must be a plain name with a string value. [query-metadata-invalid]`,
         );
      }
      expect(() => materializationWithQueryMetadata(null, { team: 3 })).toThrow(
         "[query-metadata-invalid]",
      );
   });

   it("reads string values as before", () => {
      expect(
         materializationWithQueryMetadata(null, { team: "finance" })
            ?.queryMetadata,
      ).toEqual({ team: "finance" });
   });
});
