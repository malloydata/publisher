// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Negative tests for the markdown grammar's strict parse.
//
// These exist because the bug they guard against is invisible by construction: a
// misspelled attribute or body key is simply not read, so the assertion it was
// meant to carry never runs and the scenario passes. Every case below MUST throw;
// if one silently parses, a whole class of scenario typos goes back to reporting
// success for checks that do not exist.

import { describe, expect, it } from "bun:test";
import path from "path";
import { Assert, KNOWN_RED_TAG } from "../scenarios/framework";
import type { ScenarioContext } from "../scenarios/framework";
import { statusOf } from "./report";
import { Rest } from "./rest";
import {
   closeStep,
   parseMarkdownForTest,
   parseScenarioFile,
   stepMustAssert,
} from "./scenario_md";

const FRONT = `---
id: t
package: p
---

# Title
`;

/** A minimal well-formed scenario, as the control. */
const WELL_FORMED = `${FRONT}
## Publisher

## Query rollup

\`\`\`malloy
run: daily -> { select: x }
\`\`\`

Expect:

| x |
| - |
| 1 |
`;

describe("scenario grammar: strict parse", () => {
   it("accepts a well-formed scenario", () => {
      const parsed = parseMarkdownForTest(WELL_FORMED, "t");
      expect(parsed.steps.map((s) => s.kind)).toEqual(["publisher", "query"]);
   });

   it("rejects an unknown section kind", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Bulid targets\n`, "t"),
      ).toThrow(/Unknown section kind "bulid"/);
   });

   it("rejects a misspelled body key, naming the valid ones", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build refused\n\nexcldues: secret\n`,
            "t",
         ),
      ).toThrow(/unknown body key "excldues:".*cites, excludes, reference/s);
   });

   it("rejects a misspelled header attribute, naming the valid ones", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Connection lake (row=1)\n\n\`\`\`sql\nSELECT 1\n\`\`\`\n`,
            "t",
         ),
      ).toThrow(/unknown attribute "row".*refused, rows, type/s);
   });

   // The case that actually reached the suite: a REAL key, on a kind whose branch
   // never consumed it. Syntactically plausible, silently ignored before this.
   it("rejects a valid key used on a section kind that does not read it", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Query q\n\n\`\`\`malloy\nrun: x\n\`\`\`\n\nexcludes: nope\n\nExpect:\n\n| x |\n| - |\n| 1 |\n`,
            "t",
         ),
      ).toThrow(/unknown body key "excludes:".*cites, columns, givens/s);
   });

   it("does not mistake Malloy inside a fenced block for a body key", () => {
      // `group_by:` would otherwise read as an unknown body key and reject every
      // scenario in the suite.
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Query q\n\n\`\`\`malloy\nrun: daily -> { group_by: order_date }\n\`\`\`\n\nExpect:\n\n| order_date |\n| ---------- |\n| 2026-01-01 |\n`,
         "t",
      );
      expect(parsed.steps).toHaveLength(1);
   });

   it("does not mistake a publisher env bullet for a body key", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Publisher\n\n- PUBLISHER_VERSION_PROMOTION: explicit\n`,
         "t",
      );
      expect(parsed.steps).toHaveLength(1);
      expect(parsed.steps[0]).toMatchObject({
         kind: "publisher",
         extraEnv: { PUBLISHER_VERSION_PROMOTION: "explicit" },
      });
   });

   it("refuses a removed setting on ## Publisher, by either of its names", () => {
      // The server ignores these, so a scenario naming one would read as
      // configuring something it does not.
      for (const name of [
         "PERSIST_STORAGE_MODE",
         "PUBLISHER_PERSIST_STORAGE_MODE",
         "PERSIST_COLLISION_ENFORCE",
         "PUBLISHER_PERSIST_COLLISION_ENFORCEMENT_ENABLED",
         "PUBLISHER_MATERIALIZE_GATED_SOURCES",
      ]) {
         expect(() =>
            parseMarkdownForTest(
               `${FRONT}\n## Publisher\n\n- ${name}: on\n`,
               "t",
            ),
         ).toThrow(`${name} names a removed setting`);
      }
   });

   it("refuses a storage mode on the ## Publisher header", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Publisher (off)\n`, "t"),
      ).toThrow();
   });
});

describe("scenario grammar: every step must verify something", () => {
   // A step that contributes no check looks like coverage in the report and is not.
   // The kinds below assert; the exemptions are the ones that exist purely for a
   // side effect. Pinned so an exemption is a deliberate edit, not a drive-by.
   it("requires a check from every assertion-bearing kind", () => {
      for (const kind of [
         "query",
         "connection",
         "sql",
         "buildTargets",
         "buildRefusals",
         "buildRefused",
         "orchestratedBuild",
         "compile",
         "warns",
         "rejected",
         "republish",
         "preview",
         "await",
         "delete",
         "forget",
         "destination",
         "binding",
      ]) {
         expect(stepMustAssert(kind)).toBe(true);
      }
   });

   it("exempts the side-effect-only kinds", () => {
      for (const kind of [
         "model",
         "mutate",
         "operator",
         "publisher",
         "restart",
         "bind",
         // Pure setup is a legitimate hook; requiring a check would only teach
         // authors to write a tautological assert to satisfy the rule.
         "hook",
         // Optional `expect binding:` lines; most scenarios publish to build.
         "publish",
      ]) {
         expect(stepMustAssert(kind)).toBe(false);
      }
   });
});

describe("scenario grammar: ${…} substitutions", () => {
   // An unsubstituted token can never match, so an `excludes:` carrying one would
   // pass unconditionally — a redaction check that always reports "no leak".
   it("rejects an unknown token", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build refused\n\nexcludes: password=\${pg.passwrod}\n`,
            "t",
         ),
      ).toThrow(/unknown substitution "\$\{pg\.passwrod\}"/);
   });

   it("rejects a token in a key that is never substituted", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build refused\n\ncites: host=\${pg.host}\n`,
            "t",
         ),
      ).toThrow(/"cites:" is not substituted/);
   });

   it("accepts a known token in excludes", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build refused\n\nexcludes: password=\${pg.password}\n`,
         "t",
      );
      expect(parsed.steps[0]).toMatchObject({
         kind: "buildRefused",
         excludes: "password=${pg.password}",
      });
   });
});

describe("scenario loading: hooks.ts hygiene", () => {
   // A hook no step references is dead code — usually a renamed or deleted step
   // leaving its assertions behind, never running them.
   it("rejects an exported hook that no ## Hook step references", async () => {
      const dir = path.join(import.meta.dir, "__fixtures__", "orphan-hook");
      await expect(parseScenarioFile(dir)).rejects.toThrow(
         /exports "neverReferenced" that no "## Hook" step references/,
      );
   });
});

describe("scenario grammar: prose tables vs assertion tables", () => {
   const QUERY = (body: string) => `${FRONT}\n## Query q\n${body}`;

   it("compares the table after Expect:, not one in the prose before it", () => {
      // The illustrative table must be ignored entirely — not compared, and not
      // merged into the real one (the old whole-body scan concatenated every table
      // row in a section, so a second table arrived as data rows of the first).
      const parsed = parseMarkdownForTest(
         QUERY(`
Background — the source data looks roughly like this:

| whatever | junk |
| -------- | ---- |
| a        | b    |
| c        | d    |

\`\`\`malloy
run: daily -> { select: total }
\`\`\`

Expect:

| total |
| ----- |
| 150   |
`),
         "t",
      );
      const step = parsed.steps[0] as {
         expect?: { cols: { name: string }[]; rows: string[][] };
      };
      expect(step.expect?.cols.map((c) => c.name)).toEqual(["total"]);
      expect(step.expect?.rows).toEqual([["150"]]);
   });

   it("ignores a prose table AFTER the expectation", () => {
      const parsed = parseMarkdownForTest(
         QUERY(`
\`\`\`malloy
run: daily -> { select: total }
\`\`\`

Expect:

| total |
| ----- |
| 150   |

For contrast, serving live would give:

| total |
| ----- |
| 1150  |
`),
         "t",
      );
      const step = parsed.steps[0] as { expect?: { rows: string[][] } };
      expect(step.expect?.rows).toEqual([["150"]]);
   });

   it("rejects an assertion table with no Expect: label", () => {
      expect(() =>
         parseMarkdownForTest(
            QUERY(`
\`\`\`malloy
run: daily -> { select: total }
\`\`\`

| total |
| ----- |
| 150   |
`),
            "t",
         ),
      ).toThrow(/requires an "Expect:" line/);
   });

   it("still takes an input table unlabelled (## Data is a payload, not an assertion)", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Data orders_pg.t\n\n| id:int |\n| ------ |\n| 1      |\n`,
         "t",
      );
      expect(parsed.dataSeeds[0].data.rows).toEqual([["1"]]);
   });

   it("reads per-entry ## Manifest attributes", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Manifest\n\n- a -> t_a (unplanned)\n- b -> t_b (fallback=live)\n- c -> t_c\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         entries: { src: string; unplanned: boolean; fallback?: string }[];
      };
      expect(step.entries).toEqual([
         { src: "a", table: "t_a", unplanned: true },
         {
            src: "b",
            table: "t_b",
            unplanned: false,
            fallback: "live",
         },
         { src: "c", table: "t_c", unplanned: false },
      ]);
   });

   it("rejects a misspelled ## Manifest attribute", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Manifest\n\n- a -> t_a (unplaned)\n`,
            "t",
         ),
      ).toThrow(/unknown attribute "unplaned"/);
   });

   it("reads per-source (failed) on an orchestrated build", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a\n- b -> nosuch.t_b (failed)\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         sources: {
            src: string;
            name: string;
            failed: boolean;
         }[];
      };
      expect(step.sources).toEqual([
         { src: "a", name: "t_a", failed: false },
         { src: "b", name: "nosuch.t_b", failed: true },
      ]);
   });

   it("reads per-source (reused) on an orchestrated build", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a (reused)\n- c -> t_c\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         sources: { src: string; upstreams?: string }[];
      };
      expect(step.sources.map((s) => [s.src, s.upstreams])).toEqual([
         ["a", "reused"],
         ["c", undefined],
      ]);
   });

   // A failed source built nothing to describe, and `recomputed` is no
   // longer an upstreamReuse value. Accepting either would silently drop an
   // assertion.
   it("rejects (reused) with (failed), and (recomputed)", () => {
      for (const attrs of ["failed, reused", "recomputed"]) {
         expect(() =>
            parseMarkdownForTest(
               `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a (${attrs})\n`,
               "t",
            ),
         ).toThrow(/## Build \(orchestrated\)/);
      }
   });

   it("reads expect upstreams: on a publish, and rejects a mode it does not know", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Publish\n\nexpect upstreams: rollup -> reused\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         upstreams: { source: string; mode: string }[];
      };
      expect(step.upstreams).toEqual([{ source: "rollup", mode: "reused" }]);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Publish\n\nexpect upstreams: rollup -> stacked\n`,
            "t",
         ),
      ).toThrow(/unknown mode "stacked"/);
   });

   it("rejects a misspelled orchestrated source attribute", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a (faild)\n`,
            "t",
         ),
      ).toThrow(/unknown attribute "faild"/);
   });

   // `refused` asserts the RUN failed, so it records no per-source outcome for
   // `(failed)` to check. Accepting both would silently drop the per-source
   // assertion.
   it("rejects (failed) on a refused build", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build refused (orchestrated)\n\n- a -> t_a (failed)\n`,
            "t",
         ),
      ).toThrow(/`\(failed\)` is meaningless on a refused build/);
   });

   // A run that succeeds records no reason, so `cites:` on it would match
   // nothing and the step would pass whatever the run said.
   it("rejects cites: on a build that is not refused", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a\n\ncites: nope\n`,
            "t",
         ),
      ).toThrow(/`cites:` reads a refusal/);
      const refused = parseMarkdownForTest(
         `${FRONT}\n## Build refused (orchestrated)\n\n- a -> t_a\n\ncites: nope\n`,
         "t",
      );
      expect(refused.steps[0]).toMatchObject({
         kind: "orchestratedBuild",
         refused: true,
         cites: "nope",
      });
   });

   // The two headers almost share a prefix, and they do opposite things: one
   // asserts a collection in the plan and runs nothing, the other runs a build and
   // demands it fail. Pinned because the parse order is what keeps them apart.
   it("tells ## Build refusals apart from ## Build refused", () => {
      const refusals = parseMarkdownForTest(
         `${FRONT}\n## Build refusals\n\nExpect:\n\n| source | tier    | reason |\n| ------ | ------- | ------ |\n| s      | storage | given  |\n`,
         "t",
      );
      expect(refusals.steps[0]).toMatchObject({ kind: "buildRefusals" });

      const refused = parseMarkdownForTest(
         `${FRONT}\n## Build refused\n\ncites: nope\n`,
         "t",
      );
      expect(refused.steps[0]).toMatchObject({ kind: "buildRefused" });
   });

   it("accepts an EMPTY ## Build refusals table (nothing was refused)", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build refusals\n\nExpect:\n\n| source |\n| ------ |\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         kind: string;
         expect: { rows: unknown[] };
      };
      expect(step.kind).toBe("buildRefusals");
      expect(step.expect.rows).toEqual([]);
   });

   it("rejects a ## Build refusals table with no source column", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build refusals\n\nExpect:\n\n| tier    | reason |\n| ------- | ------ |\n| storage | given  |\n`,
            "t",
         ),
      ).toThrow(/requires a "source" column/);
   });
});

describe("scenario grammar: manifest binding", () => {
   it("reads (bad) and (lost) as bind variants, and ## Binding's status", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Bind (bad)\n\n## Bind p (lost)\n\n## Binding\n\nstatus: bind_failed\n`,
         "t",
      );
      expect(
         parsed.steps.map((s) => {
            const b = s as {
               kind: string;
               pkg: string;
               variant?: string;
               status?: string;
            };
            return [b.kind, b.pkg, b.variant ?? b.status];
         }),
      ).toEqual([
         ["bind", "p", "bad"],
         ["bind", "p", "lost"],
         ["binding", "p", "bind_failed"],
      ]);
   });

   it("refuses two bind variants at once, or a shaping attribute on bad/lost", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Bind (bad, lost)\n`, "t"),
      ).toThrow(/alternatives/);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Bind (lost, fallback=live)\n`, "t"),
      ).toThrow(/never writes/);
   });

   it("requires a status on ## Binding", () => {
      expect(() => parseMarkdownForTest(`${FRONT}\n## Binding\n`, "t")).toThrow(
         /needs `status:/,
      );
   });
});

describe("scenario grammar: package versions", () => {
   it("refuses a package that is both configured and published", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Model sales/x.malloy\n\n${MODEL}\n\n` +
               `## Version sales@1.0.0\n\n${MODEL}\n`,
            "t",
         ),
      ).toThrow("either configured or published");
   });

   it("refuses (version=) on an orchestrated build, which could not carry it", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Build (orchestrated, version=1.0.0)\n\n- daily -> daily_t\n`,
            "t",
         ),
      ).toThrow("not supported with (orchestrated)");
   });

   const MODEL = "```malloy\nsource: s is orders_pg.sql('SELECT 1 as n')\n```";

   it("reads a published version, its scope, and a refusal's reason", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Version sales@1.2.0 (scope=version)\n\n${MODEL}\n\n` +
            `## Version sales@1.2.0 (refused)\n\n${MODEL}\n\nreason: VERSION_CONFLICT\n`,
         "t",
      );
      expect(
         parsed.steps.map((s) => {
            const v = s as {
               kind: string;
               pkg: string;
               version: string;
               scope?: string;
               refused: boolean;
               reason?: string;
            };
            return [v.kind, v.pkg, v.version, v.scope, v.refused, v.reason];
         }),
      ).toEqual([
         ["version", "sales", "1.2.0", "version", false, undefined],
         ["version", "sales", "1.2.0", undefined, true, "VERSION_CONFLICT"],
      ]);
   });

   it("refuses a version step with no model, or with no version", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Version sales@1.0.0\n`, "t"),
      ).toThrow(/missing a ```malloy block/);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Version sales\n\n${MODEL}\n`, "t"),
      ).toThrow(/expected <package>@<version>/);
   });

   it("refuses a reason on a step that does not expect a refusal", () => {
      // A reason with nothing refused would assert nothing: the publish is
      // checked for success, and the reason never read.
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Version sales@1.0.0\n\n${MODEL}\n\nreason: VERSION_CONFLICT\n`,
            "t",
         ),
      ).toThrow(/describe a refusal/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Archive sales@1.0.0\n\nreason: VERSION_IS_LATEST\n`,
            "t",
         ),
      ).toThrow(/describes a refusal/);
   });

   it("reads latest, archive and unarchive as one lifecycle kind", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Latest sales@1.0.0\n\n## Archive sales@1.1.0 (refused)\n\nreason: VERSION_IS_LATEST\n\n## Unarchive sales@1.1.0\n`,
         "t",
      );
      expect(
         parsed.steps.map((s) => {
            const v = s as { kind: string; action: string; refused: boolean };
            return [v.kind, v.action, v.refused];
         }),
      ).toEqual([
         ["versionLifecycle", "latest", false],
         ["versionLifecycle", "archive", true],
         ["versionLifecycle", "unarchive", false],
      ]);
   });

   it("reads (version=) on a query and a publish, and rejects it where it means nothing", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Publish sales (version=1.0.0)\n\n## Query q (version=1.0.0)\n\n` +
            "```malloy\nrun: s -> { select: n }\n```\n\nExpect:\n\n| n |\n| - |\n| 1 |\n",
         "t",
      );
      expect(
         parsed.steps.map((s) => (s as { versionId?: string }).versionId),
      ).toEqual(["1.0.0", "1.0.0"]);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Restart (version=1.0.0)\n`, "t"),
      ).toThrow(/unknown attribute "version"/);
   });

   it("reads a ledger count relative to this build's migrations", () => {
      const count = (text: string) =>
         (
            parseMarkdownForTest(
               `${FRONT}\n## Stop\n\n## Ledger\n\ncount: ${text}\n`,
               "t",
            ).steps[1] as { count?: unknown }
         ).count;
      expect(count("all")).toEqual({ all: true, fewer: 0 });
      expect(count("all - 1")).toEqual({ all: true, fewer: 1 });
      expect(count("all-2")).toEqual({ all: true, fewer: 2 });
      expect(count("27")).toBe(27);
      expect(() => count("all + 1")).toThrow(/all - <n>/);
   });

   it("reads the store steps: Stop, Store, Ledger, Move store, Restart (refused)", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Stop\n\n## Store rename\n\n` +
            "```sql\nUPDATE schema_migrations SET name = 'x' WHERE version = 5\n```\n\n" +
            "## Ledger\n\ncount: 19\n\nExpect:\n\n| version | name | checksum |\n| ------- | ---- | -------- |\n| 5 | x | this release |\n\n" +
            "## Move store\n\n## Restart (refused)\n\ncites: PUBLISHER_STORE_MIGRATION_CHANGED\n",
         "t",
      );
      expect(parsed.steps.map((s) => s.kind)).toEqual([
         "stop",
         "store",
         "ledger",
         "move",
         "restart",
      ]);
      const ledger = parsed.steps[2] as { count?: number; expect?: unknown };
      expect(ledger.count).toBe(19);
      expect(ledger.expect).toBeDefined();
      expect(parsed.steps[4]).toMatchObject({
         refused: true,
         cites: "PUBLISHER_STORE_MIGRATION_CHANGED",
      });
   });

   it("reads a Rows step: a SELECT on the stopped store, compared to its Expect table", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Stop\n\n## Rows versions\n\n` +
            "```sql\nSELECT version_id AS version, seq FROM versions ORDER BY seq\n```\n\n" +
            "Expect:\n\n| version | seq |\n| ------- | --- |\n| 1.0.0 | 1 |\n",
         "t",
      );
      expect(parsed.steps[1]).toMatchObject({
         kind: "rows",
         label: "versions",
         sql: "SELECT version_id AS version, seq FROM versions ORDER BY seq",
      });
      expect(
         (
            parsed.steps[1] as { expect: { cols: { name: string }[] } }
         ).expect.cols.map((c) => c.name),
      ).toEqual(["version", "seq"]);
   });

   it("takes a harness token in a Rows step's sql, and refuses an unknown one", () => {
      const rows = (token: string) =>
         parseMarkdownForTest(
            `${FRONT}\n## Rows secret\n\n` +
               `\`\`\`sql\nSELECT '\${${token}}' AS n\n\`\`\`\n\nExpect:\n\n| n |\n| - |\n| 1 |\n`,
            "t",
         );
      expect(rows("pg.password").steps[0]).toMatchObject({
         sql: "SELECT '${pg.password}' AS n",
      });
      expect(() => rows("pg.passwrod")).toThrow(
         /unknown substitution "\$\{pg\.passwrod\}" in the sql/,
      );
   });

   it("refuses an attribute a Rows step does not take", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Rows versions (refused)\n\n` +
               "```sql\nSELECT 1 AS n\n```\n\nExpect:\n\n| n |\n| - |\n| 1 |\n",
            "t",
         ),
      ).toThrow(/refused/);
   });

   it("refuses a Rows step that writes, or that has no Expect table", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Rows edit\n\n` +
               "```sql\nDELETE FROM versions\n```\n\nExpect:\n\n| n |\n| - |\n| 0 |\n",
            "t",
         ),
      ).toThrow(/must be a read/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Rows versions\n\n` + "```sql\nSELECT 1 AS n\n```\n",
            "t",
         ),
      ).toThrow(/requires an "Expect:" line/);
   });

   it("rejects a malformed store step", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Restart (refused)\n`, "t"),
      ).toThrow(/\(refused\) and `cites:` go together/);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Restart\n\ncites: X\n`, "t"),
      ).toThrow(/\(refused\) and `cites:` go together/);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Store edit\n`, "t"),
      ).toThrow(/needs a ```sql block/);
      expect(() => parseMarkdownForTest(`${FRONT}\n## Ledger\n`, "t")).toThrow(
         /needs `count: <n>`, an Expect: table, or both/,
      );
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Ledger\n\nExpect:\n\n| name |\n| ---- |\n| x |\n`,
            "t",
         ),
      ).toThrow(/needs a "version" column/);
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n## Move root\n`, "t"),
      ).toThrow(/the step is `## Move store`/);
   });

   it("requires a version column in ## Versions, and rejects one it cannot compare", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Versions sales\n\nExpect:\n\n| latest |\n| ------ |\n| true   |\n`,
            "t",
         ),
      ).toThrow(/needs a "version" column/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Versions sales\n\nExpect:\n\n| version | lateset |\n| ------- | ------- |\n| 1.0.0   | true    |\n`,
            "t",
         ),
      ).toThrow(/unknown: lateset/);
   });
});

describe("scenario grammar: known-red marks", () => {
   const KR_FRONT = FRONT.replace("package: p", "tags: known-red\npackage: p");
   const query = (header: string) =>
      `## ${header}\n\n\`\`\`malloy\nrun: daily -> { select: x }\n\`\`\`\n\nExpect:\n\n| x |\n| - |\n| 1 |\n`;

   it("records the step a (known-red) section adds, with its filter", () => {
      const parsed = parseMarkdownForTest(
         `${KR_FRONT}\n## Publisher\n\n${query("Query a")}\n${query("Query a (again, known-red=row)")}`,
         "t",
      );
      const marked = parsed.steps.filter((s) => parsed.knownRedSteps.has(s));
      expect(marked.map((s) => [s.kind, parsed.knownRedSteps.get(s)])).toEqual([
         ["query", "row"],
      ]);
   });

   it("refuses a known-red scenario that marks no step", () => {
      expect(() =>
         parseMarkdownForTest(`${KR_FRONT}\n${query("Query a")}`, "t"),
      ).toThrow(/tagged known-red but marks no step/);
   });

   it("refuses a (known-red) step in a scenario not tagged known-red", () => {
      expect(() =>
         parseMarkdownForTest(`${FRONT}\n${query("Query a (known-red)")}`, "t"),
      ).toThrow(/not tagged known-red/);
   });

   it("refuses known-red= with an empty filter, which would match every check", () => {
      for (const header of ["Query a (known-red=)", "Query a (known-red= )"]) {
         expect(() =>
            parseMarkdownForTest(`${KR_FRONT}\n${query(header)}`, "t"),
         ).toThrow(/known-red= needs a check-name substring/);
      }
   });

   it("never marks the step's own 'asserted nothing' check", () => {
      // A whole-step mark on a step that recorded nothing: the guard's check is
      // added after the mark, so it stays enforced.
      const empty = new Assert("t");
      closeStep(empty, "query", 0, true);
      expect(empty.checks).toEqual([
         expect.objectContaining({
            name: 'step "query" asserted nothing',
            ok: false,
         }),
      ]);
      expect(empty.checks[0].knownRed).toBeUndefined();

      // The control: a check the step did record is marked.
      const recorded = new Assert("t");
      recorded.fail("a: row 1 col x", "expected 1, got 2");
      closeStep(recorded, "query", 0, true);
      expect(recorded.checks.map((c) => [c.name, c.knownRed])).toEqual([
         ["a: row 1 col x", true],
      ]);
   });

   it("refuses (known-red) on a section that runs no step", () => {
      expect(() =>
         parseMarkdownForTest(
            `${KR_FRONT}\n## Note (known-red)\n\n> x\n\n${query("Query a")}`,
            "t",
         ),
      ).toThrow(/runs no step/);
   });
});

describe("scenario run: a whole-step known-red mark on a query", () => {
   // Run the fixture's `## Query a (known-red)` against a stub server, the way
   // run.ts does (a throw becomes "scenario threw" plus `error`), and read the
   // verdict with the report's own statusOf.
   const runAgainst = async (
      answer: () => Response,
   ): Promise<ReturnType<typeof statusOf>> => {
      const server = Bun.serve({ port: 0, fetch: answer });
      try {
         const scenario = await parseScenarioFile(
            path.join(import.meta.dir, "__fixtures__", "known-red-query"),
         );
         const rest = new Rest(`http://localhost:${server.port}`, "default");
         const ctx = {
            usePublisher: async () => rest,
            restOf: () => rest,
            envFor: (logical: string) => logical,
         } as unknown as ScenarioContext;
         const assert = new Assert(scenario.id);
         let error: string | undefined;
         try {
            await scenario.run(ctx, assert);
         } catch (e) {
            error = (e as Error).message;
            assert.fail("scenario threw", error);
         }
         return statusOf({ scenario, assert, error }, KNOWN_RED_TAG);
      } finally {
         server.stop(true);
      }
   };

   it("reads a wrong answer as KRED", async () => {
      const result = JSON.stringify([{ x: 2 }]);
      expect(await runAgainst(() => Response.json({ result }))).toBe(
         "known-red",
      );
   });

   it("reads a query that errors as FAIL", async () => {
      expect(
         await runAgainst(() =>
            Response.json({ error: "boom" }, { status: 500 }),
         ),
      ).toBe("fail");
   });
});
