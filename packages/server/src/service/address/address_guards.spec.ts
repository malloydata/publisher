// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Structural guards on who produces an address (docs/addressing-design.md
 * §6, Address 2): read off every non-spec module under src/ (test helpers
 * excepted) with the parser `bun run lint` uses.
 *
 * - Only service/address/ builds an extract address or a text address, and
 *   hashes through address/digest.ts.
 * - `makeDigest`, the compiler's key, is called only where today's
 *   connection digests and today's stored address (until the flip) are
 *   made: an exact list, which only shrinks.
 * - No build plan reaches a caller's givens: every `getBuildTargets` call
 *   goes through `buildTargetsOf`, and no caller of it passes options, so a
 *   build reads only the `given:` defaults its text holds, which the text
 *   address hashes.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = path.resolve(import.meta.dir, "../..");

// eslint-disable-next-line @typescript-eslint/no-require-imports
const { parse } = require("@typescript-eslint/parser") as {
   parse(code: string, options: { sourceType: "module"; loc?: boolean }): Node;
};

type Node = {
   type: string;
   callee?: Node;
   name?: string;
   property?: Node;
   arguments?: Node[];
   id?: Node | null;
   quasis?: { value: { raw: string } }[];
   [key: string]: unknown;
};

function sourceFiles(): string[] {
   return fs
      .readdirSync(SRC, { recursive: true, encoding: "utf8" })
      .map((f) => f.split(path.sep).join("/"))
      .filter(
         (f) =>
            f.endsWith(".ts") &&
            !f.endsWith(".spec.ts") &&
            !f.endsWith(".d.ts") &&
            f !== "api.ts" &&
            !f.startsWith("test_helpers/"),
      )
      .sort();
}

function* nodes(node: unknown): Generator<Node> {
   if (!node || typeof node !== "object") return;
   if (Array.isArray(node)) {
      for (const n of node) yield* nodes(n);
      return;
   }
   const n = node as Node;
   if (typeof n.type === "string") yield n;
   for (const [key, value] of Object.entries(n)) {
      if (key === "parent" || key === "loc" || key === "range") continue;
      if (value && typeof value === "object") yield* nodes(value);
   }
}

/** The name a call's callee ends in: `f(…)` and `x.f(…)` are both `f`. */
function calleeName(call: Node): string | undefined {
   const callee = call.callee;
   if (!callee) return undefined;
   if (callee.type === "Identifier") return callee.name;
   if (callee.type === "MemberExpression") return callee.property?.name;
   return undefined;
}

const parsed = new Map<string, Node>();
for (const file of sourceFiles()) {
   parsed.set(
      file,
      parse(fs.readFileSync(path.join(SRC, file), "utf8"), {
         sourceType: "module",
      }),
   );
}

/** Each file with a call to `name`, and how many arguments each call passes. */
function callsOf(name: string): Map<string, number[]> {
   const out = new Map<string, number[]>();
   for (const [file, ast] of parsed) {
      for (const n of nodes(ast)) {
         if (n.type !== "CallExpression" || calleeName(n) !== name) continue;
         out.set(file, [...(out.get(file) ?? []), n.arguments?.length ?? 0]);
      }
   }
   return out;
}

/** The files that declare a function `name`. */
function declaring(name: string): string[] {
   const out: string[] = [];
   for (const [file, ast] of parsed) {
      for (const n of nodes(ast)) {
         if (n.type === "FunctionDeclaration" && n.id?.name === name) {
            out.push(file);
         }
      }
   }
   return out.sort();
}

describe("only the address module produces an address", () => {
   it("declares the extract and text addresses in service/address/ alone", () => {
      expect(declaring("extractPhysicalName")).toEqual([
         "service/address/extract_name.ts",
      ]);
      expect(declaring("storedTextAddress")).toEqual([
         "service/address/stored_address.ts",
      ]);
      expect(declaring("storedIdentity")).toEqual([
         "service/address/stored_identity.ts",
      ]);
   });

   it("spells an extract address (`<target>__x<hash>`) in the address module alone", () => {
      const spelling: string[] = [];
      for (const [file, ast] of parsed) {
         for (const n of nodes(ast)) {
            if (n.type !== "TemplateLiteral") continue;
            const raws = (n.quasis ?? []).map((q) => q.value.raw);
            // `…__x${hash}`, a hash after the marker: not `__x${depth}`.
            if (
               raws.some((r, i) => r.endsWith("}__x") || (i > 0 && r === "__x"))
            ) {
               spelling.push(file);
            }
         }
      }
      expect([...new Set(spelling)].sort()).toEqual([
         "service/address/extract_name.ts",
      ]);
   });

   it("hashes in the address module through digest.ts alone", () => {
      const hashing = [...callsOf("createHash").keys()].filter((f) =>
         f.startsWith("service/address/"),
      );
      expect(hashing).toEqual(["service/address/digest.ts"]);
   });

   it("calls the compiler's makeDigest only where a connection digest or today's address is made", () => {
      // Each entry only leaves: the flip deletes today's address, and with
      // it addressing.ts's entry.
      expect([...callsOf("makeDigest").keys()].sort()).toEqual([
         "service/connection.ts",
         "service/materialization/plan/addressing.ts",
         "service/secret_free_digest.ts",
      ]);
   });
});

describe("no build reads a caller's givens", () => {
   it("calls getBuildTargets only through buildTargetsOf", () => {
      expect([...callsOf("getBuildTargets").keys()]).toEqual([
         "service/build_statement.ts",
      ]);
   });

   it("never passes buildTargetsOf options", () => {
      const calls = callsOf("buildTargetsOf");
      expect(calls.size).toBeGreaterThan(0);
      for (const [file, args] of calls) {
         expect({ file, args }).toEqual({
            file,
            args: args.map(() => 2),
         });
      }
   });
});
