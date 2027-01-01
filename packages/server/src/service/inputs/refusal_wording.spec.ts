// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   extractExpired,
   ModelRefusedError,
   SourceRefusedError,
   VersionLoadRefusedError,
} from "../../errors";
import {
   finishFinding,
   type LoadFinding,
   modelRefused,
   statusFinding,
   tableEntryMissing,
   tableExpiredFinding,
   type UnservedTableCode,
} from "./binding_check";
import type { InputContract } from "./contract";
import { callerFinding, operatorFinding } from "./explanation";
import type { Finding } from "./judge";
import { refusalFindingFor } from "./refusal";
import type { InputVerdict } from "./verdict";

// A refusal names its subject once, in its own prefix, and the finding's
// text follows as a clause about that subject: never "Source orders is
// refused: Source a source reads …".

const WHERE = { environment: "e", package: "p" };
const AT = new Date("2026-12-12T00:00:00.000Z");

/** A stored finding for `code` on `orders`, as the binding check records it. */
function stored(code: string): LoadFinding {
   return {
      id: "0",
      scope: "source",
      cause: "origin",
      code,
      severity: "error",
      message: "(stored text, replaced in the caller's form)",
      why: "(stored why)",
      location: { sourceName: "orders" },
      phase: "load",
      detectedAt: AT.toISOString(),
   } as LoadFinding;
}

const count = (text: string, word: string): number =>
   text.split(word).length - 1;

/** The text after the refusal's own prefix. */
function clauseOf(message: string, prefix: string): string {
   expect(message.startsWith(prefix)).toBe(true);
   return message.slice(prefix.length);
}

const SOURCE_CODES = [
   "load-type-field-missing",
   "load-type-field-mismatch",
   "load-table-missing",
   "load-table-unreadable",
   "load-check-incomplete",
   "extract-origin-unreachable",
   "some-future-code",
];
const UNSERVED: UnservedTableCode[] = [
   "load-table-expired",
   "load-table-unbuilt",
   "load-table-withdrawn",
];

describe("a source refusal names its source once", () => {
   it("reads the column-missing case as one sentence about the source", () => {
      const error = new SourceRefusedError(
         "d_src",
         statusFinding(stored("load-type-field-missing")),
      );
      expect(error.message).toStartWith(
         "Source d_src is refused: it reads a column its input no longer has. A column in the version's contract",
      );
   });

   for (const code of SOURCE_CODES) {
      it(`${code}: the clause after the prefix names no source`, () => {
         const message = new SourceRefusedError(
            "d_src",
            statusFinding(stored(code)),
         ).message;
         const clause = clauseOf(message, "Source d_src is refused: ");
         // The finding's own sentence; its `why` may speak of "the source".
         expect(clause.split(". ")[0]).not.toMatch(/\bsource\b/i);
         expect(clause[0]).toBe(clause[0]?.toLowerCase());
         expect(count(message, "d_src")).toBe(1);
      });
   }

   for (const code of UNSERVED) {
      it(`${code}: a stored table's refusal names its source once`, () => {
         const message = new SourceRefusedError(
            "orders",
            tableExpiredFinding("orders", WHERE, AT, undefined, code),
         ).message;
         const clause = clauseOf(message, "Source orders is refused: ");
         expect(clause).not.toMatch(/\ba source\b|\bsource orders\b/i);
         expect(clause[0]).toBe(clause[0]?.toLowerCase());
         expect(count(message, "orders")).toBe(1);
      });
   }

   it("an expired extract names its target once", () => {
      const message = extractExpired(
         "credible.orders",
         { sourceName: "orders", modelPath: "m.malloy" },
         tableExpiredFinding("credible.orders", WHERE, AT),
      ).message;
      expect(message).toStartWith(
         "Source credible.orders is refused: its stored table is past its freshness bound.",
      );
      expect(count(message, "credible.orders")).toBe(1);
   });
});

describe("a refusal whose finding is a source the named one reads", () => {
   it("does not pin the finding on the source queried", () => {
      const message = new SourceRefusedError(
         "flights",
         statusFinding(stored("load-type-field-missing")),
         undefined,
         true,
      ).message;
      expect(message).toStartWith(
         "Source flights is refused: a source it reads reads a column its input no longer has.",
      );
      expect(
         new SourceRefusedError(
            "flights",
            tableExpiredFinding("carriers", WHERE, AT),
            undefined,
            true,
         ).message,
      ).toStartWith(
         "Source flights is refused: the stored table of a source it reads is past its freshness bound.",
      );
   });
});

describe("a connection that is another kind of database", () => {
   // Its code is also that of inputs that could not be checked. This one was.
   const KIND: Finding = {
      kind: "dialect_changed",
      expected: "duckdb",
      found: "postgres",
   };
   const INPUT = {
      connectionName: "wh",
      handle: "t_orders",
      origin: "inferred",
      columns: [],
   } as unknown as InputContract;
   const WHY = "Set the connection back to the kind of database";
   const found = finishFinding(
      operatorFinding({ input: INPUT, finding: KIND }, "orders"),
      WHERE,
      AT,
   );

   it("is what a refused query or build says", () => {
      const told = finishFinding(
         callerFinding([{ input: INPUT, finding: KIND }], {
            name: "orders",
            def: undefined,
            hasAccessRule: true,
         }),
         WHERE,
         AT,
      );
      for (const finding of [told, statusFinding(found)]) {
         expect(new SourceRefusedError("orders", finding).message).toStartWith(
            `Source orders is refused: a connection that it reads through is now another kind of database. ${WHY}`,
         );
         expect(
            new SourceRefusedError(undefined, finding, undefined, true).message,
         ).toStartWith(
            `This query is refused: a connection that a source it reads reads through is now another kind of database. ${WHY}`,
         );
      }
      expect(told.code).toBe("load-table-unreadable");
   });

   it("is what /status says, with no name and neither kind", () => {
      const { code, message, why } = statusFinding(found);
      expect(code).toBe("load-table-unreadable");
      expect(message).toBe(
         "A connection that a source reads through is now another kind of database.",
      );
      expect(why).toStartWith(WHY);
      expect(why).not.toMatch(/duckdb|postgres/);
   });

   it("is not said of an input that could not be checked", () => {
      expect(
         new SourceRefusedError("orders", stored("load-table-unreadable"))
            .message,
      ).toStartWith(
         "Source orders is refused: its input could not be checked.",
      );
   });
});

describe("the finding a source refusal names", () => {
   const on = (code: string, sourceName: string): LoadFinding => ({
      ...stored(code),
      location: { sourceName },
   });
   const verdict = (findings: LoadFinding[]): InputVerdict => ({
      connectionName: "c",
      handle: "h",
      verdict: "refused",
      reason: "refused",
      findings,
      at: AT.toISOString(),
   });

   it("is the queried source's own finding, not the verdict's first", () => {
      const named = refusalFindingFor(
         verdict([
            on("load-table-missing", "carriers"),
            on("load-type-field-missing", "flights"),
         ]),
         "flights",
      );
      expect(named?.readThrough).toBe(false);
      expect(named?.finding.code).toBe("load-type-field-missing");
      expect(
         new SourceRefusedError(
            "flights",
            named!.finding,
            undefined,
            named!.readThrough,
         ).message,
      ).toStartWith(
         "Source flights is refused: it reads a column its input no longer has.",
      );
   });

   it("is the first finding, read through, when none is the source's own", () => {
      const named = refusalFindingFor(
         verdict([
            on("load-table-missing", "carriers"),
            on("load-type-field-missing", "airports"),
         ]),
         "flights",
      );
      expect(named?.readThrough).toBe(true);
      expect(named?.finding.code).toBe("load-table-missing");
   });

   it("is undefined for a verdict with no findings", () => {
      expect(refusalFindingFor(verdict([]), "flights")).toBeUndefined();
   });
});

describe("the named form", () => {
   it("names a stored table's source as 'source <name>' for every code", () => {
      const draft = tableEntryMissing({
         sourceName: "orders",
         sourceEntityId: "e1",
      });
      expect(draft.message).toBe(
         "The manifest bound to the version binds no table for the stored table of source orders.",
      );
   });
});

describe("the caller's form of a finding reads without a model name", () => {
   it("says 'A source', never 'Source a source'", () => {
      expect(statusFinding(stored("load-type-field-missing")).message).toBe(
         "A source reads a column its input no longer has.",
      );
      expect(statusFinding(stored("load-table-missing")).message).toBe(
         "The input of a source does not exist.",
      );
      expect(statusFinding(stored("load-table-expired")).message).toBe(
         "The stored table of a source is past its freshness bound.",
      );
   });
});

describe("a model or version refusal names its subject once", () => {
   const finding = (draft: ReturnType<typeof modelRefused>): LoadFinding =>
      ({
         ...draft,
         id: "0",
         phase: "load",
         detectedAt: AT.toISOString(),
      }) as LoadFinding;

   it("a model file that did not compile", () => {
      const message = new ModelRefusedError(
         "broken.malloy",
         finding(
            modelRefused("broken.malloy", "'x' is not defined", {
               code: "load-model-refused",
            }),
         ),
      ).message;
      expect(message).toBe(
         "Model file broken.malloy did not compile, so it is refused. 'x' is not defined",
      );
   });

   it("a model file whose import did not compile", () => {
      const message = new ModelRefusedError(
         "a.malloy",
         finding(
            modelRefused("a.malloy", "'x' is not defined", {
               code: "load-import-refused",
               imported: "b.malloy",
            }),
         ),
      ).message;
      expect(message).toBe(
         "Model file a.malloy imports b.malloy, which did not compile, so a.malloy is refused. 'x' is not defined",
      );
   });

   it("a version whose curation file did not compile", () => {
      const message = new VersionLoadRefusedError([
         finding(
            modelRefused("index.malloy", "'x' is not defined", {
               code: "load-curation-refused",
            }),
         ),
      ]).message;
      expect(message).toBe(
         "The version's curation file index.malloy did not compile, so the version is refused. 'x' is not defined",
      );
      expect(count(message, "refused")).toBe(1);
   });
});
