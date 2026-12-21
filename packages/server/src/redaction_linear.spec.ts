// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The redactor reads caller-controlled text, so every pass must stay linear:
 * each audience runs over adversarial inputs (100 KB, 3 MB for one) within a time bound, and
 * no pattern in redaction.ts nests an unbounded quantifier.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import ts from "typescript";
import { redactSecrets, type RedactionAudience } from "./redaction";

const SIZE = 100_000;

function repeated(unit: string, tail = "!"): string {
   return unit.repeat(Math.ceil(SIZE / unit.length)) + tail;
}

const ADVERSARIAL: [string, string][] = [
   ["-a", repeated("-a")],
   [".a", repeated(".a")],
   ["=", repeated("=")],
   [":", repeated(":")],
   ["quotes", repeated(`'"`)],
   ["%25", repeated("%25")],
   ["%2525 run", "%26sig%3D%" + "25".repeat(SIZE / 2)],
   ["encoded params", repeated("%26sig%3Dx")],
   ["s3 hosts", repeated("https://a.s3-a-a-a-a-a-a-a-a-a-a-a-a-a-a-a-a-a.x! ")],
   ["one long s3 host", "https://a.s3" + "-a".repeat(SIZE / 2) + "!"],
   ["URIs without @", repeated("postgres://u:p/")],
   ["schemes", repeated("a://")],
   ["special schemes", repeated("https:")],
   ["special schemes before a slash run", repeated("https:" + "/".repeat(500))],
   [
      "special schemes before a mixed run",
      repeated("https:" + "/\\".repeat(250)),
   ],
   ["one long slash run", "https:" + "/".repeat(SIZE) + "u:"],
   ["slash runs, userinfo, no @", repeated("https:///u:p,")],
   ["colons with no @", repeated("a:b")],
   // 3 MB: slicing to the run's last `@` per match is quadratic (390 ms at 800 KB, 11 s here); `,` is a URL start, so the digest's opener opens on each too.
   [
      "special schemes, user and password, no slash or @",
      "https:u:p,".repeat(300_000) + "!",
   ],
   ["ws, wss and ftp schemes", repeated("ws:wss:ftp:")],
   ["letters before ://", "a".repeat(SIZE) + "://"],
   ["password=", repeated("password=")],
   ["quoted keys", repeated(`"password":`)],
   ["colon names", repeated("password: ")],
   ["escaped quotes", `"password":"` + '\\"'.repeat(SIZE / 2)],
   ["PEM markers", repeated("-----BEGIN PRIVATE KEY-----")],
   ["CREATE SECRET", "CREATE SECRET s (" + repeated("SECRET '")],
   ["bearer", repeated("Bearer ")],
   ["JWT-like", repeated("eyJaaaa.")],
   ["Authorization", repeated("Authorization: a ")],
];

const AUDIENCES: RedactionAudience[] = ["caller", "operator", "digest"];

describe("every redaction pass is linear", () => {
   for (const [name, input] of ADVERSARIAL) {
      it(name, () => {
         for (const audience of AUDIENCES) {
            const started = performance.now();
            redactSecrets(input, audience);
            // 1.5 s a megabyte: a Windows runner takes ~1.5 s on the 3 MB input that a quadratic pass takes 11 s on here.
            expect(performance.now() - started).toBeLessThan(
               1500 * Math.max(1, input.length / 1_000_000),
            );
         }
      });
   }
});

/**
 * Whether a pattern's source quantifies, without bound, a group that itself
 * holds an unbounded quantifier (`(a+)*`, `(?:x(?!y*))*`): the shape that
 * backtracks exponentially or quadratically.
 */
function nestsUnboundedQuantifier(source: string): boolean {
   const groups: boolean[] = [];
   let inClass = false;
   const unboundedAt = (i: number): boolean =>
      source[i] === "*" ||
      source[i] === "+" ||
      (source[i] === "{" && /^\{\d*,\}/.test(source.slice(i)));
   for (let i = 0; i < source.length; i++) {
      const c = source[i];
      if (c === "\\") {
         i++;
         if (unboundedAt(i + 1) && groups.length > 0) {
            groups[groups.length - 1] = true;
         }
         continue;
      }
      if (inClass) {
         if (c === "]") {
            inClass = false;
            if (unboundedAt(i + 1) && groups.length > 0) {
               groups[groups.length - 1] = true;
            }
         }
         continue;
      }
      if (c === "[") {
         inClass = true;
      } else if (c === "(") {
         groups.push(false);
      } else if (c === ")") {
         const inner = groups.pop() ?? false;
         if (inner && unboundedAt(i + 1)) return true;
         const outer = inner || unboundedAt(i + 1);
         if (outer && groups.length > 0) groups[groups.length - 1] = true;
      } else if (unboundedAt(i + 1) && groups.length > 0) {
         groups[groups.length - 1] = true;
      }
   }
   return false;
}

describe("no pattern in redaction.ts nests an unbounded quantifier", () => {
   it("finds the shape it bans", () => {
      expect(nestsUnboundedQuantifier("(a+)*")).toBe(true);
      expect(nestsUnboundedQuantifier("s3([.-][a-z0-9-]+)*\\.com")).toBe(true);
      expect(nestsUnboundedQuantifier("(?:(?!%(?:25)*x)[^&])*")).toBe(true);
      expect(nestsUnboundedQuantifier("(?:\\\\.|[^'\\\\])*")).toBe(false);
      expect(nestsUnboundedQuantifier("(?:[A-Za-z]+\\s+)?x")).toBe(false);
   });

   it("in every regular expression literal and String.raw pattern", () => {
      const file = path.join(__dirname, "redaction.ts");
      const sf = ts.createSourceFile(
         file,
         fs.readFileSync(file, "utf8"),
         ts.ScriptTarget.Latest,
         true,
      );
      const sources: string[] = [];
      const visit = (node: ts.Node): void => {
         if (ts.isRegularExpressionLiteral(node)) {
            sources.push(node.text.slice(1, node.text.lastIndexOf("/")));
         } else if (
            ts.isTaggedTemplateExpression(node) &&
            node.tag.getText(sf) === "String.raw"
         ) {
            // An interpolation is a name alternation: an atom.
            sources.push(
               node.template.getText(sf).replace(/\$\{[^}]*\}/g, "x"),
            );
         }
         ts.forEachChild(node, visit);
      };
      visit(sf);
      expect(sources.length).toBeGreaterThan(20);
      expect(sources.filter(nestsUnboundedQuantifier)).toEqual([]);
   });
});
