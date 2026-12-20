// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { createHash } from "crypto";
import {
   canonicalJson,
   digest,
   sha256Bytes,
   sha256Hex,
   sha256Stream,
   short,
} from "./digest";
import { extractPhysicalName } from "./extract_name";

describe("the one hash and encoding", () => {
   it("equals JSON.stringify on arrays and primitives", () => {
      const value = ["s", 1, null, ["a", ["b", 2]], true, [undefined]];
      expect(canonicalJson(value)).toBe(JSON.stringify(value));
   });

   it("sorts object keys by code unit, dropping an undefined value", () => {
      expect(canonicalJson({ b: 1, a: { d: 2, c: undefined, B: 3 } })).toBe(
         '{"a":{"B":3,"d":2},"b":1}',
      );
   });

   it("hashes UTF-8 text and bytes alike", () => {
      expect(sha256Hex("é")).toBe(sha256Hex(Buffer.from("é", "utf8")));
      expect(digest(["s/1", "x"])).toBe(
         createHash("sha256").update('["s/1","x"]').digest("hex"),
      );
      expect(short("abcdef", 3)).toBe("abc");
   });

   it("keeps an extract's address byte-identical to its hand-rolled preimage", () => {
      const input = {
         environmentName: "prod",
         packageName: "sales",
         declaration: {
            connection: "Credible",
            target: "Orders",
            queryText: "q is pg . table ( 't' ) -> { select: * }",
            ancestors: [{ name: "a", text: "source: a is b" }],
            readsConnections: ["pg", "x"],
         },
         connectionIdentities: { pg: "postgres:abc" },
         files: ["b", "a"],
      };
      const d = input.declaration;
      const before = createHash("sha256")
         .update(
            JSON.stringify([
               "publisher-extract/1",
               input.environmentName,
               input.packageName,
               d.connection.toLowerCase(),
               d.target.toLowerCase(),
               d.queryText,
               d.ancestors.map((a) => [a.name, a.text]),
               d.readsConnections.map((c) => [
                  c,
                  (input.connectionIdentities as Record<string, string>)[c] ??
                     null,
               ]),
               ["files", [...input.files].sort()],
            ]),
         )
         .digest("hex")
         .slice(0, 16);
      expect(extractPhysicalName(input)).toBe(`orders__x${before}`);
   });
});

/**
 * The canonical-JSON encoders the server had before this one replaced them,
 * kept here as the oracle: on the values they were given, each must equal
 * `canonicalJson`.
 */
const REPLACED: Record<string, (value: unknown) => string> = {
   // package_revision, connection's attachment digest, the DuckDB setup
   // identity and the input contract's compare: a sorting replacer.
   replacer: (value) =>
      JSON.stringify(value, (_key, v: unknown) =>
         v !== null && typeof v === "object" && !Array.isArray(v)
            ? Object.fromEntries(
                 Object.entries(v as Record<string, unknown>).sort(
                    ([a], [b]) => (a < b ? -1 : a > b ? 1 : 0),
                 ),
              )
            : v,
      ),
   // The binding record's digest and the first digest.ts: sort, then stringify.
   sortThenStringify: (value) => {
      const sorted = (v: unknown): unknown =>
         Array.isArray(v)
            ? v.map(sorted)
            : v !== null && typeof v === "object"
              ? Object.fromEntries(
                   Object.keys(v)
                      .sort()
                      .map((k) => [
                         k,
                         sorted((v as Record<string, unknown>)[k]),
                      ]),
                )
              : v;
      return JSON.stringify(sorted(value));
   },
   // The get_context page key: built as text.
   asText: function asText(value: unknown): string {
      if (Array.isArray(value)) return `[${value.map(asText).join(",")}]`;
      if (value && typeof value === "object") {
         const entries = Object.entries(value as Record<string, unknown>)
            .filter(([, v]) => v !== undefined)
            .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
         return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${asText(v)}`).join(",")}}`;
      }
      return JSON.stringify(value) ?? "null";
   },
};

const CORPUS: unknown[] = [
   null,
   "s",
   3.5,
   true,
   [],
   {},
   ["publisher-table/1", "env", "pkg", "m.malloy", "s", null],
   { b: 1, a: { d: [1, { y: 1, x: 2 }], c: null }, e: undefined },
   { B: "x", a: "y", _: "z", é: 1, Z: [undefined, null, { k: undefined }] },
   { generation: 2, handles: [{ name: "h", reason: "provider", at: "2026" }] },
   {
      skills: [
         { name: "s", files: { "b.md": "sha256:1", "a.md": "sha256:2" } },
      ],
   },
   [
      ["a", "string", "binary"],
      ["b", "INTEGER", null],
   ],
];

describe("canonicalJson replaces the encoders before it", () => {
   for (const [name, encode] of Object.entries(REPLACED)) {
      it(`equals the ${name} encoder on plain data`, () => {
         for (const value of CORPUS) {
            expect(canonicalJson(value)).toBe(encode(value));
         }
      });
   }

   it("orders integer-like keys first, as any object does", () => {
      // The one place the text-built page key differed: a key like "10".
      expect(canonicalJson({ b: 1, "10": 2, "9": 3 })).toBe(
         '{"9":3,"10":2,"b":1}',
      );
   });

   it("honours toJSON", () => {
      expect(canonicalJson({ at: new Date(0) })).toBe(
         '{"at":"1970-01-01T00:00:00.000Z"}',
      );
   });

   it("spells a value JSON has no text for as null", () => {
      expect(canonicalJson(undefined)).toBe("null");
   });
});

describe("the hash function", () => {
   it("streams to the hash of its parts concatenated", () => {
      const bytes = Buffer.from([0, 1, 2, 255]);
      expect(sha256Stream().update("a").update("\0").update(bytes).hex()).toBe(
         createHash("sha256")
            .update(Buffer.concat([Buffer.from("a\0"), bytes]))
            .digest("hex"),
      );
   });

   it("gives the raw bytes of the same digest", () => {
      expect(sha256Bytes("é").toString("hex")).toBe(sha256Hex("é"));
      expect(sha256Bytes("x").toString("base64")).toBe(
         createHash("sha256").update("x").digest("base64"),
      );
   });
});
