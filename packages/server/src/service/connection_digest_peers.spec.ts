// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { digestSharedConnectionNames } from "./connection_digest_peers";

describe("connections that may share a digest", () => {
   it("pairs connections with one fingerprint, whatever else they are", () => {
      expect(
         digestSharedConnectionNames([
            {
               name: "a",
               type: "postgres",
               fingerprint: "fp",
               postgresConnection: { host: "h1" },
            },
            {
               name: "b",
               type: "snowflake",
               fingerprint: "fp",
               snowflakeConnection: { account: "x" },
            },
            { name: "c", type: "postgres", fingerprint: "other" },
         ] as never),
      ).toEqual(new Set(["a", "b"]));
   });

   it("pairs two BigQuery connections on one project, whatever their credentials", () => {
      expect(
         digestSharedConnectionNames([
            {
               name: "a",
               type: "bigquery",
               bigqueryConnection: {
                  defaultProjectId: "p",
                  serviceAccountKeyJson: "{1}",
               },
            },
            {
               name: "b",
               type: "bigquery",
               bigqueryConnection: {
                  defaultProjectId: "p",
                  serviceAccountKeyJson: "{2}",
               },
            },
            {
               name: "c",
               type: "bigquery",
               bigqueryConnection: { defaultProjectId: "q" },
            },
         ] as never),
      ).toEqual(new Set(["a", "b"]));
   });

   it("pairs no connections whose digests differ, nor DuckDB's own", () => {
      expect(
         digestSharedConnectionNames([
            { name: "a", type: "postgres", postgresConnection: { host: "h1" } },
            { name: "b", type: "postgres", postgresConnection: { host: "h2" } },
            { name: "c", type: "duckdb" },
            { name: "d", type: "duckdb" },
         ] as never).size,
      ).toBe(0);
   });
});
