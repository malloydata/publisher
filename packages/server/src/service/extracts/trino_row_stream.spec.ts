// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { TrinoConnection } from "@malloydata/db-trino";
import { describe, expect, it } from "bun:test";
import { recordConnectionType } from "../connection_type";
import {
   namedValue,
   trinoRowStream,
   withQueryMetadata,
} from "./trino_row_stream";

describe("the Trino row stream's statement", () => {
   it("leads with the build's query metadata, as the connection's driver writes it", () => {
      const connection = new TrinoConnection("tr", undefined, {
         server: "http://localhost:8080",
         catalog: "memory",
      });
      expect(
         withQueryMetadata(connection, "SELECT 1", {
            publisher_class: "materialize",
         }),
      ).toBe('-- publisher_class="materialize"\nSELECT 1');
      expect(withQueryMetadata(connection, "SELECT 1", undefined)).toBe(
         "SELECT 1",
      );
   });

   it("is sent on the extract's own session, tagged, and answers rows by column name, numbers exact", async () => {
      const config = {
         name: "tr",
         type: "trino",
         trinoConnection: { server: "http://coord:8080", catalog: "memory" },
      };
      const connection = recordConnectionType(
         new TrinoConnection("tr", undefined, {
            server: "http://coord:8080",
            catalog: "memory",
         }),
         "trino",
         { config },
      );
      const sent: { body?: string; headers: Record<string, string> }[] = [];
      const fetchImpl = (async (_url: string, init: RequestInit) => {
         sent.push({
            body: init.body as string | undefined,
            headers: init.headers as Record<string, string>,
         });
         return new Response(
            '{"columns":[{"name":"id","type":"bigint","typeSignature":{"rawType":"bigint","arguments":[]}}],"data":[[9223372036854775807]],"stats":{"state":"FINISHED"}}',
         );
      }) as unknown as typeof fetch;
      const rows: Record<string, unknown>[] = [];
      for await (const row of trinoRowStream(
         connection,
         "SELECT id FROM t",
         undefined,
         { publisher_class: "materialize" },
         fetchImpl,
      )) {
         rows.push(row);
      }
      expect(rows).toEqual([{ id: "9223372036854775807" }]);
      expect(sent[0].body).toBe(
         '-- publisher_class="materialize"\nSELECT id FROM t',
      );
      expect(sent[0].headers["X-Trino-Time-Zone"]).toBe("UTC");
   });
});

describe("the Trino row stream's values", () => {
   it("keeps a field named __proto__ as its own", () => {
      const value = namedValue([1], {
         rawType: "row",
         arguments: [
            {
               kind: "NAMED_TYPE",
               value: {
                  fieldName: { name: "__proto__" },
                  typeSignature: { rawType: "bigint", arguments: [] },
               },
            },
         ],
      }) as Record<string, unknown>;
      expect(Object.hasOwn(value, "__proto__")).toBe(true);
      expect(JSON.stringify(value)).toBe('{"__proto__":1}');
   });

   const sig = (
      rawType: string,
      args: { kind: string; value: unknown }[] = [],
   ) => ({
      rawType,
      arguments: args,
   });
   const field = (name: string | undefined, typeSignature: unknown) => ({
      kind: "NAMED_TYPE",
      value: {
         ...(name !== undefined ? { fieldName: { name } } : {}),
         typeSignature,
      },
   });

   it("names a row's fields from its type signature, at any depth, whatever the names hold", () => {
      const item = sig("row", [
         field("a, b", sig("varchar")),
         field("tags", sig("array", [{ kind: "TYPE", value: sig("bigint") }])),
      ]);
      const list = sig("array", [{ kind: "TYPE", value: item }]);
      expect(namedValue([["x", ["9223372036854775807"]], null], list)).toEqual([
         { "a, b": "x", tags: ["9223372036854775807"] },
         null,
      ]);
      expect(namedValue(null, item)).toBeNull();
      expect(namedValue("2026-01-01", sig("date"))).toBe("2026-01-01");
   });

   it("refuses a row field with no name", () => {
      expect(() =>
         namedValue([1], sig("row", [field(undefined, sig("integer"))])),
      ).toThrow("no name");
   });
});
