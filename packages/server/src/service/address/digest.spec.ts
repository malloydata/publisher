// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { createHash } from "crypto";
import { canonicalJson, digest, sha256Hex, short } from "./digest";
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
