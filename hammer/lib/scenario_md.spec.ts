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
import {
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

   it("parses each ## Destination action", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}
## Destination tables

Expect:

| name |
| ---- |
| a    |

## Destination drop a (schema=analytics)

## Destination cleanup (snapshots=7d, files=0s)

deleted: 1

## Destination files (dest=other)

Expect:

| table |
| ----- |
| b     |
`,
         "t",
      );
      expect(
         parsed.steps.map((s) =>
            s.kind === "destination"
               ? [
                    s.action,
                    s.dest,
                    s.schema,
                    s.table,
                    s.snapshotsAgeMs,
                    s.filesAgeMs,
                    s.deleted,
                 ]
               : s.kind,
         ),
      ).toEqual([
         ["tables", "lake", "main", undefined, undefined, undefined, undefined],
         ["drop", "lake", "analytics", "a", undefined, undefined, undefined],
         ["cleanup", "lake", "main", undefined, 7 * 864e5, 0, 1],
         ["files", "other", "main", undefined, undefined, undefined, undefined],
      ]);
   });

   it("parses a refused listing, and a destination's metadata schema", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}
## Connection fresh (type=ducklake, metadataSchema=tenant_fresh)

## Destination tables (dest=fresh)

status: 404
`,
         "t",
      );
      expect(parsed.connectionDecls).toEqual([
         {
            env: "default",
            name: "fresh",
            kind: "ducklake",
            metadataSchema: "tenant_fresh",
         },
      ]);
      const step = parsed.steps[0]!;
      expect(step.kind === "destination" && [step.action, step.status]).toEqual(
         ["tables", 404],
      );
   });

   it("parses (within=) on ## Destination tables, and refuses it elsewhere", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Destination tables (within=5s)\n\nExpect:\n\n| name |\n| ---- |\n| a    |\n`,
         "t",
      );
      const step = parsed.steps[0]!;
      expect(step.kind === "destination" && step.withinMs).toBe(5000);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Destination files (within=5s)\n\nExpect:\n\n| table |\n| ----- |\n| a     |\n`,
            "t",
         ),
      ).toThrow(/applies only to ## Destination tables/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Destination tables (within=5s)\n\nstatus: 404\n`,
            "t",
         ),
      ).toThrow(/not a status/);
      for (const bad of ["0s", "61s", "5", "500ms"])
         expect(() =>
            parseMarkdownForTest(
               `${FRONT}\n## Destination tables (within=${bad})\n\nExpect:\n\n| name |\n| ---- |\n| a    |\n`,
               "t",
            ),
         ).toThrow(/takes 1s to 60s/);
   });

   it("rejects status: anywhere it would not be compared", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Destination files\n\nstatus: 404\n`,
            "t",
         ),
      ).toThrow(/applies only to ## Destination tables/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Destination tables\n\nstatus: 404\n\nExpect:\n\n| name |\n| ---- |\n| a    |\n`,
            "t",
         ),
      ).toThrow(/not both/);
   });

   it("parses dataPath=recorded on a ducklake connection, and only there", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Connection nb (type=ducklake, dataPath=recorded)\n`,
         "t",
      );
      expect(parsed.connectionDecls).toEqual([
         {
            env: "default",
            name: "nb",
            kind: "ducklake",
            recordedDataPath: true,
         },
      ]);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Connection pg2 (type=postgres, dataPath=recorded)\n`,
            "t",
         ),
      ).toThrow(/applies only to type=ducklake/);
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Connection nb (type=ducklake, dataPath=bucket)\n`,
            "t",
         ),
      ).toThrow(/must be "recorded"/);
   });

   it("rejects a metadataSchema on anything but a ducklake connection", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Connection pg2 (type=postgres, metadataSchema=s)\n`,
            "t",
         ),
      ).toThrow(/applies only to type=ducklake/);
   });

   it("requires a stated window on ## Destination cleanup", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Destination cleanup (files=0s)\n`,
            "t",
         ),
      ).toThrow(/snapshots=<n>/);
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
         `${FRONT}\n## Manifest\n\n- a -> t_a @ lake (unplanned)\n- b -> t_b @ lake (fallback=live)\n- c -> t_c @ lake\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         entries: { src: string; unplanned: boolean; fallback?: string }[];
      };
      expect(step.entries).toEqual([
         { src: "a", table: "t_a", dest: "lake", unplanned: true },
         {
            src: "b",
            table: "t_b",
            dest: "lake",
            unplanned: false,
            fallback: "live",
         },
         { src: "c", table: "t_c", dest: "lake", unplanned: false },
      ]);
   });

   it("rejects a misspelled ## Manifest attribute", () => {
      expect(() =>
         parseMarkdownForTest(
            `${FRONT}\n## Manifest\n\n- a -> t_a @ lake (unplaned)\n`,
            "t",
         ),
      ).toThrow(/unknown attribute "unplaned"/);
   });

   it("reads per-source (failed) on an orchestrated build", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a @ lake\n- b -> nosuch.t_b @ lake (failed)\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         sources: {
            src: string;
            name: string;
            dest: string;
            failed: boolean;
         }[];
      };
      expect(step.sources).toEqual([
         { src: "a", name: "t_a", dest: "lake", failed: false },
         { src: "b", name: "nosuch.t_b", dest: "lake", failed: true },
      ]);
   });

   it("reads per-source (reused) / (recomputed) on an orchestrated build", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a @ lake (reused)\n- b -> t_b @ lake (recomputed)\n- c -> t_c @ lake\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         sources: { src: string; upstreams?: string }[];
      };
      expect(step.sources.map((s) => [s.src, s.upstreams])).toEqual([
         ["a", "reused"],
         ["b", "recomputed"],
         ["c", undefined],
      ]);
   });

   // A source cannot have read its upstream's table AND recomputed it, and a
   // failed source built nothing to describe. Accepting either pair would keep
   // one assertion and silently drop the other.
   it("rejects (reused) with (recomputed), and either with (failed)", () => {
      for (const attrs of [
         "reused, recomputed",
         "failed, reused",
         "recomputed, failed",
      ]) {
         expect(() =>
            parseMarkdownForTest(
               `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a @ lake (${attrs})\n`,
               "t",
            ),
         ).toThrow(/## Build \(orchestrated\)/);
      }
   });

   it("reads expect upstreams: on a publish, and rejects a mode it does not know", () => {
      const parsed = parseMarkdownForTest(
         `${FRONT}\n## Publish\n\nexpect upstreams: rollup -> reused\nexpect upstreams: other -> recomputed\n`,
         "t",
      );
      const step = parsed.steps[0] as {
         upstreams: { source: string; mode: string }[];
      };
      expect(step.upstreams).toEqual([
         { source: "rollup", mode: "reused" },
         { source: "other", mode: "recomputed" },
      ]);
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
            `${FRONT}\n## Build (orchestrated)\n\n- a -> t_a @ lake (faild)\n`,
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
            `${FRONT}\n## Build refused (orchestrated)\n\n- a -> t_a @ lake (failed)\n`,
            "t",
         ),
      ).toThrow(/`\(failed\)` is meaningless on a refused build/);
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
            `${FRONT}\n## Build (orchestrated, version=1.0.0)\n\n- daily -> daily_t @ lake\n`,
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
