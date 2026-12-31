// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { type GivenValue } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import {
   AccessDeniedError,
   internalErrorToHttpError,
   NotQueryableError,
} from "../../../src/errors";
import { hasCallerAuthorizeAnnotation } from "../../../src/service/governance/authorize";
import { Environment } from "../../../src/service/environment/environment";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import { governorOf } from "../../../src/test_helpers/governor";
import { parsePackageName } from "../../../src/service/core/identity";
import { heldModel } from "../../../src/test_helpers/spec_environment";

/** The rows of a query result, whatever wrapper the result carries them in. */
function rowsOf(result: unknown): unknown[] {
   const rows = (result as { result?: { data?: { array_value?: unknown[] } } })
      ?.result?.data?.array_value;
   if (!Array.isArray(rows)) throw new Error("result carries no rows");
   return rows;
}

// End-to-end gate on the /compile path. Exercises environment.compileSource
// through a real installed package, not just the Model primitives — pins that
// the early gate AND the compiled-source backstop fire, the latter REGARDLESS of
// includeSql (a compile-time schema oracle is closed even with no SQL extraction).

const MANIFEST = {
   name: "pkg",
   description: "compile-gate",
};

// `gated` is locked to $ROLE='analyst'; `open_src` is unrestricted; `row_gated`
// is locked by a ROW-FIELD condition (`org_id`), not just a given.
const MODEL = `##! experimental { givens composite_sources }

#(secure)
given:
  ROLE :: string
  GROUPS :: number[]
  TAGS :: string[]

#(authorize) 'analyst' = $ROLE
source: gated is duckdb.sql("SELECT 1 as x") extend {
  measure: c is count()
}

source: open_src is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }

#(authorize) true
source: open_true is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }

#(authorize) 'x' in $TAGS
source: tagged is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }

#(access_filter) org_id in $GROUPS
source: row_gated is duckdb.sql("SELECT 1 as x, 1 as org_id") extend {
  measure: c is count()
}

#(access_filter) org_id in $GROUPS
source: row_pair is duckdb.sql("SELECT 1 as x, 1 as org_id UNION ALL SELECT 2, 2") extend {
  measure: c is count()
}

source: combo is compose(row_pair, open_src)

query: q_gated is gated -> { select: x }
query: q_row is row_pair -> { select: x, org_id }
query: q_open is open_src -> { select: x }
source: qs_gated is gated -> { select: x }
`;

/**
 * MODEL with every gate line removed, on BOTH routes.
 *
 * The tests below submit a caller edit that has dropped the author's gate, and
 * assert the on-disk gate denies anyway. They must drop ALL of them: a leftover
 * gate byte in caller-submitted text is refused up front by
 * `assertNoCallerAuthorizeAnnotation` (a BadRequestError), which is a different
 * refusal than the one under test and would pass for the wrong reason.
 */
const withoutGates = (model: string): string =>
   model
      .split("\n")
      .filter(
         (line) =>
            !line.trimStart().startsWith("#(authorize)") &&
            !line.trimStart().startsWith("#(access_filter)"),
      )
      .join("\n");

describe("compile-path authorize gate (compileSource)", () => {
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-compile-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(
            stagingPath,
            {
               "model.malloy": MODEL,
            },
            { manifest: MANIFEST },
         ),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const compile = (source: string, givens?: Record<string, GivenValue>) =>
      env.compileSource("pkg", "model.malloy", source, false, givens);

   it("denies a direct gated source without the satisfying given (early gate)", async () => {
      await expect(
         compile("run: gated -> { aggregate: c }"),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("denies a gated source reached via the LAST run: statement (backstop, includeSql=false)", async () => {
      // The pre-compile lock sees `gated` wherever it appears, so this denies
      // before compile. The compiled-source backstop still runs when no SQL is
      // requested; this pins that a last-statement gate is not a compile error.
      await expect(
         compile(
            "run: open_src -> { aggregate: c }\nrun: gated -> { aggregate: c }",
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("ADMITS the gated source at APPEND scope when every given the gate reads is supplied — the authoring loop", async () => {
      // Scope "append" compiles the caller's text against a VIRTUAL model, so
      // the run target's `SourceDef` belongs to a different `ModelDef` than
      // the gate model's — but `collectAuthorizeEntryPointGates`'s fold-in
      // (`model.ts`) replaces that ephemeral entry with the ON-DISK "gated"
      // entry by CONTENT (same label/exprs/selfContained), whose `struct` IS
      // a `this.modelDef.contents` value. `resolveGraftTarget` then resolves
      // it directly, and the `checkOnly` decidable escape admits: every given
      // the gate reads (`ROLE`) was supplied. Denying here protected nothing
      // the query path doesn't already enforce (a query still gets FILTERED
      // rows, never raw ones) while making a gated source un-authorable.
      const { problems } = await compile("run: gated -> { aggregate: c }", {
         ROLE: "analyst",
      });
      expect(problems).toEqual([]);
   });

   it("REFUSES at APPEND scope when the LOCK's given does not satisfy it — the lock is truth-evaluated on /compile", async () => {
      // If "may this caller reach this source at all" is what `#(authorize)`
      // means, then reading the source's SQL is reaching it. So the lock is
      // evaluated here, not merely checked for presence. The accepted cost:
      // an author outside the group can no longer compile-check a locked
      // source.
      await expect(
         compile("run: gated -> { aggregate: c }", { ROLE: "nobody" }),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("ADMITS at APPEND scope once the LOCK's given satisfies it", async () => {
      const { problems } = await compile("run: gated -> { aggregate: c }", {
         ROLE: "analyst",
      });
      expect(problems).toEqual([]);
   });

   describe("a source the caller's text extends from a gated one (append scope)", () => {
      const run = (name: string) => `run: ${name} -> { aggregate: c }`;
      const extend = (base: string) =>
         `source: mine is ${base} extend {}\n${run("mine")}`;
      const twoHop = (base: string) =>
         `source: mine is ${base} extend {}\nsource: again is mine extend {}\n${run("again")}`;
      const compileSql = (
         source: string,
         givens?: Record<string, GivenValue>,
      ) => env.compileSource("pkg", "model.malloy", source, true, givens);

      for (const includeSql of [false, true]) {
         const go = includeSql ? compileSql : compile;
         const sql = includeSql ? " with includeSql" : "";

         it(`ADMITS an extend of a lock the caller satisfies${sql}`, async () => {
            const { problems } = await go(extend("gated"), { ROLE: "analyst" });
            expect(problems).toEqual([]);
         });

         it(`ADMITS a two-hop extend${sql}`, async () => {
            const { problems } = await go(twoHop("gated"), { ROLE: "analyst" });
            expect(problems).toEqual([]);
         });

         it(`ADMITS an extend of a literal \`#(authorize) true\` source${sql}`, async () => {
            const { problems } = await go(extend("open_true"));
            expect(problems).toEqual([]);
         });

         it(`ADMITS an extend of a membership lock${sql}`, async () => {
            const { problems } = await go(extend("tagged"), { TAGS: ["x"] });
            expect(problems).toEqual([]);
         });

         it(`ADMITS an extend of a row-gated source once its given is supplied${sql}`, async () => {
            const { problems } = await go(extend("row_gated"), {
               GROUPS: [1],
            });
            expect(problems).toEqual([]);
         });
      }

      for (const go of [compile, compileSql]) {
         it("REFUSES an extend of a lock the caller does not satisfy", async () => {
            await expect(
               go(extend("gated"), { ROLE: "nobody" }),
            ).rejects.toBeInstanceOf(AccessDeniedError);
            await expect(
               go(twoHop("gated"), { ROLE: "nobody" }),
            ).rejects.toBeInstanceOf(AccessDeniedError);
         });

         it("REFUSES an extend of a row-gated source whose given went unsupplied", async () => {
            await expect(go(extend("row_gated"))).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });
      }

      describe("at the compiled-runnable backstop alone", () => {
         // The early text gate would refuse these first; neutralize it so only
         // `assertAuthorizedForRunnable` is under test.
         const backstopOnly = async () => {
            const pkg = await env.getPackage(parsePackageName("pkg"));
            const model = await heldModel(pkg, "model.malloy");
            spyOn(model!, "assertAuthorizedForText").mockResolvedValue(
               undefined,
            );
         };

         it("REFUSES a wrong-role extend", async () => {
            await backstopOnly();
            await expect(
               compileSql(extend("gated"), { ROLE: "nobody" }),
            ).rejects.toBeInstanceOf(AccessDeniedError);
            await expect(
               compileSql(twoHop("gated"), { ROLE: "nobody" }),
            ).rejects.toBeInstanceOf(AccessDeniedError);
         });

         it("still ADMITS a right-role extend", async () => {
            await backstopOnly();
            const { problems } = await compileSql(extend("gated"), {
               ROLE: "analyst",
            });
            expect(problems).toEqual([]);
         });

         it("keeps a walk entry that has no on-disk twin (fails closed)", async () => {
            const pkg = await env.getPackage(parsePackageName("pkg"));
            const model = await heldModel(pkg, "model.malloy");
            const internals = governorOf(model!) as unknown as {
               entryPointGatesBySource: Map<
                  string,
                  { label: string; route: string; exprs: string[] }[]
               >;
               foldRequestDeclaredTwins(
                  own: string,
                  text: string,
                  walked: unknown[],
               ): unknown[];
            };
            const [twin] = internals.entryPointGatesBySource.get("gated")!;
            const ephemeral = { ...twin, label: "mine" };
            const sentinel = { ...twin, label: "mine", exprs: ["false"] };
            const folded = internals.foldRequestDeclaredTwins(
               "mine",
               "source: mine is gated extend {}",
               [ephemeral, sentinel],
            );
            expect(folded).toEqual([twin, sentinel]);
         });
      });
   });

   describe("a derivation the caller declares through a model query or query source, on both endpoints", () => {
      const pick = (text: string) => `${text}\nrun: mine -> { select: x }`;
      const shapes: Record<string, string> = {
         "a query source straight over a gated source": pick(
            "source: mine is gated -> { select: x }",
         ),
         "a caller query over a gated source, extended": `query: q is gated -> { select: x }\nsource: mine is q extend {}\nrun: mine -> { select: x }`,
         "an extend of a model named query": pick(
            "source: mine is q_gated extend {}",
         ),
         "an extend of a model query source": pick(
            "source: mine is qs_gated extend {}",
         ),
         "a caller join to an extend of a model named query": `source: m is q_gated extend {}\nsource: mine is open_src extend { join_one: j is m on j.x = x }\nrun: mine -> { select: x, jx is j.x }`,
         "a caller join to an extend of a gated source": `source: m is gated extend {}\nsource: mine is open_src extend { join_one: j is m on j.x = x }\nrun: mine -> { select: x, jx is j.x }`,
      };
      const admitted = { ROLE: "analyst" };
      const refused = { ROLE: "nobody" };
      const sqlOf = (text: string, givens?: Record<string, GivenValue>) =>
         env.compileSource("pkg", "model.malloy", text, true, givens);
      const queryOf = async (
         text: string,
         givens: Record<string, GivenValue>,
      ) => {
         const model = await heldModel(
            await env.getPackage(parsePackageName("pkg")),
            "model.malloy",
         );
         const { compactResult, result } = await model!.runQuery(
            unrecordedAudit(),
            { query: text, givens, responseShape: "full" },
         );
         return {
            rows: compactResult as unknown as Record<string, unknown>[],
            sql: result.sql ?? "",
         };
      };

      for (const [name, text] of Object.entries(shapes)) {
         it(`ADMITS ${name} for a caller the lock admits`, async () => {
            expect((await queryOf(text, admitted)).rows).toHaveLength(1);
            expect((await compile(text, admitted)).problems).toEqual([]);
            expect((await sqlOf(text, admitted)).problems).toEqual([]);
         });

         it(`REFUSES ${name} for a caller the lock refuses`, async () => {
            await expect(queryOf(text, refused)).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
            await expect(compile(text, refused)).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
            await expect(sqlOf(text, refused)).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });
      }

      it("ADMITS an extend of an UNGATED model named query for any caller", async () => {
         const text = pick("source: mine is q_open extend {}");
         expect((await queryOf(text, refused)).rows).toHaveLength(1);
         expect((await compile(text, refused)).problems).toEqual([]);
      });

      describe("a row gate reached through a model named query", () => {
         const text = pick("source: mine is q_row extend {}");

         it("returns the FILTERED rows /query returns for the authored equivalent, with the filter in the SQL", async () => {
            const { rows, sql } = await queryOf(text, { GROUPS: [1] });
            expect(rows).toEqual([{ x: 1 }]);
            expect(sql).toMatch(/"org_id" IN \(1\)/);
            const authored = await queryOf("run: q_row -> { select: x }", {
               GROUPS: [1],
            });
            expect(authored.rows).toEqual(rows);
         });

         it("denies a caller who never supplied the given, on both endpoints", async () => {
            await expect(queryOf(text, {})).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
            await expect(compile(text)).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });

         it("admits /compile once the given is supplied", async () => {
            expect((await compile(text, { GROUPS: [1] })).problems).toEqual([]);
         });
      });

      describe("a derivation that drops or rebinds the gate field", () => {
         // `/compile` runs no binding check and executes nothing, so it admits what `/query` refuses.
         const text = pick(
            "source: mine is row_gated extend { except: org_id }",
         );

         it("is refused by /query's binding guard", async () => {
            await expect(queryOf(text, { GROUPS: [1] })).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });

         it("is admitted by /compile today, the known gap", async () => {
            expect((await compile(text, { GROUPS: [1] })).problems).toEqual([]);
         });
      });

      describe("fails closed", () => {
         const modelInternals = async () => {
            const model = await heldModel(
               await env.getPackage(parsePackageName("pkg")),
               "model.malloy",
            );
            return governorOf(model!) as unknown as {
               queries: { name: string; sourceName?: string }[];
               entryPointGatesBySource: Map<
                  string,
                  { label: string; route: string; exprs: string[] }[]
               >;
               foldRequestDeclaredTwins(
                  own: string,
                  text: string,
                  walked: unknown[],
               ): unknown[];
            };
         };

         it("denies a named query that carries no source name (an import hop)", async () => {
            const internals = await modelInternals();
            const query = internals.queries.find((q) => q.name === "q_gated")!;
            const saved = query.sourceName;
            query.sourceName = undefined;
            try {
               const text = pick("source: mine is q_gated extend {}");
               await expect(queryOf(text, admitted)).rejects.toBeInstanceOf(
                  AccessDeniedError,
               );
               await expect(compile(text, admitted)).rejects.toBeInstanceOf(
                  AccessDeniedError,
               );
            } finally {
               query.sourceName = saved;
            }
         });

         it("denies a derivation past the name budget", async () => {
            const hops = Array.from(
               { length: 70 },
               (_, i) =>
                  `source: s${i + 1} is ${i === 0 ? "gated" : `s${i}`} extend {}`,
            );
            const text = `${hops.join("\n")}\nrun: s70 -> { select: x }`;
            await expect(queryOf(text, admitted)).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });

         it("denies a composite whose resolved member carries a row gate", async () => {
            const text = pick("source: mine is combo extend {}");
            await expect(queryOf(text, { GROUPS: [1] })).rejects.toBeInstanceOf(
               AccessDeniedError,
            );
         });

         it("keeps a sentinel entry beside a twin found through a named query", async () => {
            const internals = await modelInternals();
            const [twin] = internals.entryPointGatesBySource.get("gated")!;
            const ephemeral = { ...twin, label: "mine" };
            const sentinel = { ...twin, label: "mine", exprs: ["false"] };
            expect(
               internals.foldRequestDeclaredTwins(
                  "mine",
                  "source: mine is q_gated extend {}",
                  [ephemeral, sentinel],
               ),
            ).toEqual([twin, sentinel]);
         });
      });
   });

   it("ADMITS a row-field #(access_filter) at APPEND scope on PRESENCE, not value", async () => {
      // The other route keeps the `checkOnly` decidable escape: a filter has
      // no whole-source answer to evaluate, and `/compile` returns a schema
      // rather than rows, so admitting once the caller has engaged with the
      // gate reveals nothing a query would not already answer with (possibly
      // empty) filtered rows. `GROUPS: [-1]` matches nothing, and compiles.
      const { problems } = await compile("run: row_gated -> { aggregate: c }", {
         GROUPS: [-1],
      });
      expect(problems).toEqual([]);
   });

   it("leaves an ungated source compilable without any given", async () => {
      const { problems } = await compile("run: open_src -> { aggregate: c }");
      expect(problems).toEqual([]);
   });

   it("decides a caller join's lock at APPEND scope, with includeSql", async () => {
      const query =
         "run: open_src extend { join_cross: g is gated } -> { aggregate: g.c }";
      await expect(
         env.compileSource("pkg", "model.malloy", query, true, {
            ROLE: "nobody",
         }),
      ).rejects.toThrow(new AccessDeniedError('Access denied for source "g".'));
      const { problems, sql } = await env.compileSource(
         "pkg",
         "model.malloy",
         query,
         true,
         { ROLE: "analyst" },
      );
      expect(problems).toEqual([]);
      expect(sql).toBeDefined();
   });

   it("holds a caller join to a row-field #(access_filter) to its givens at APPEND scope", async () => {
      const query =
         "run: open_src extend { join_cross: r is row_gated } -> { aggregate: r.c }";
      await expect(compile(query)).rejects.toBeInstanceOf(AccessDeniedError);
      const { problems } = await compile(query, { GROUPS: [-1] });
      expect(problems).toEqual([]);
   });

   it("decides the lock of a caller join to a caller source over a parenthesised base, at APPEND scope with includeSql", async () => {
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            "source: mine is ((gated)) extend { dimension: `source: mine is open_src` is 1 }\nrun: open_src extend { join_one: m is mine on x = m.x } -> { aggregate: m.c }",
            true,
            { ROLE: "nobody" },
         ),
      ).rejects.toThrow(new AccessDeniedError('Access denied for source "m".'));
   });

   // A file or package submission is the author's own file, so its joins are
   // author joins.
   for (const scope of ["file", "package"] as const) {
      it(`does not gate an author join at ${scope.toUpperCase()} scope`, async () => {
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            `${withoutGates(MODEL)}
source: joined_author is duckdb.sql("SELECT 1 as x") extend {
  join_one: ag is gated on x = ag.x
}
run: joined_author -> { aggregate: ag.c }`,
            scope === "file",
            { ROLE: "nobody" },
            scope,
         );
         expect(problems).toEqual([]);
      });
   }

   for (const scope of ["file", "package"] as const) {
      it(`denies an unrun extend of a gated model named query at ${scope.toUpperCase()} scope`, async () => {
         await expect(
            env.compileSource(
               "pkg",
               "model.malloy",
               `${withoutGates(MODEL)}\nsource: mine is q_gated extend {}`,
               scope === "file",
               { ROLE: "nobody" },
               scope,
            ),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      });
   }

   it("rejects an authorize annotation in the submitted source", async () => {
      // /compile appends the text to the model, so a caller-declared gate would
      // land alongside the author's — and includeSql makes this the door worth
      // the most to an attacker.
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            `#(authorize) true
             source: mine is gated extend {}
             run: mine -> { aggregate: c }`,
            true,
         ),
      ).rejects.toThrow(/authorize` annotation is not permitted/);
   });

   it("denies a gate laundered through an unrelated annotation, with includeSql", async () => {
      // No "authorize" byte in the request: the render tag alone used to move
      // `gated`'s annotations off the struct and hand back its SQL.
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            `# some_render_tag
             source: mine is gated extend {}
             run: mine -> { aggregate: c }`,
            true,
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   // The `file`-scope backstop discovers a run target's gate by walking the
   // COMPILED RUNNABLE's own struct (`resolveRunTargetStruct`), which reflects
   // whatever text the caller submitted. A caller who strips the
   // `#(authorize)` annotation from that text compiles a struct with no gate
   // of its own — so the walk alone finds nothing. `Model.
   // collectAuthorizeEntryPointGates` also folds in `gateModel`'s own
   // on-disk `entryPointGatesBySource` entries for the run target's source
   // name, which the caller's submitted text cannot edit, so the gate is
   // still found and — being row-level with no `recompile` step to apply a
   // filter to — still denies.
   it("denies when the submitted edit deletes the gate (file scope)", async () => {
      const withoutGate = withoutGates(MODEL);
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            `${withoutGate}\nrun: gated -> { aggregate: c }`,
            false,
            undefined,
            "file",
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("denies a gated final run after an open decoy, with the gate stripped (file scope)", async () => {
      const withoutGate = withoutGates(MODEL);
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            `${withoutGate}
run: open_src -> { aggregate: c }
run: gated -> { aggregate: c }`,
            false,
            undefined,
            "file",
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("a brand-new model path cannot bypass an imported source gate", async () => {
      await expect(
         env.compileSource(
            "pkg",
            "scratch.malloy",
            `import "model.malloy"
run: gated -> { aggregate: c }`,
            true,
            undefined,
            "file",
         ),
      ).rejects.toBeInstanceOf(NotQueryableError);
   });

   // Same fold-in as the two tests above, for a file added since the last
   // package load: `Environment.compileSource` compiles that on-disk file
   // fresh as an ephemeral `gateModel` (`Model.create`, reading the real
   // file, not the caller's substituted text), so its
   // `entryPointGatesBySource` is still authoritative and still denies.
   it("denies for a file added since the last load, with its gate stripped, when the caller supplies no given", async () => {
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "stale.malloy"),
         MODEL,
      );
      const submitted = `${withoutGates(MODEL)}\nrun: gated -> { aggregate: c }`;

      await expect(
         env.compileSource(
            "pkg",
            "stale.malloy",
            submitted,
            false,
            undefined,
            "file",
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);

      // A caller who DOES supply every given the on-disk gate reads is
      // compiling their own authoring loop, and compile never runs the query
      // — see `Model.authorizeAndBindRunnable`'s `checkOnly` branch. The gate
      // still applies in full on the query path.
      await expect(
         env.compileSource(
            "pkg",
            "stale.malloy",
            submitted,
            false,
            { ROLE: "analyst" },
            "file",
         ),
      ).resolves.toBeDefined();
   });

   // Boundary: this package has no index.malloy, so the query boundary is
   // inert. These refusals are the lock, and they happen before compile.
   describe("a locked name is decided wherever it appears (append scope)", () => {
      const refused = [
         ["uppercase RUN:", "RUN: gated -> { group_by: nope }"],
         ["backtick name", "run: `gated` -> { group_by: nope }"],
         ["escaped backtick", "run: `\\gated` -> { group_by: nope }"],
         ["parentheses", "run: (gated) -> { group_by: nope }"],
         ["compose", "run: compose(gated, open_src) -> { aggregate: c }"],
         [
            "nested is",
            "source: a is ((gated)) extend {}\nrun: a -> { group_by: nope }",
         ],
         [
            "gated run first",
            "run: gated -> { group_by: nope }\nrun: open_src -> { aggregate: c }",
         ],
         [
            "newline string does not hide the alias",
            "run: open_src -> { where: s = 'x\n}\nsource: a is gated extend {}\nrun: a -> { group_by: nope }",
         ],
         [
            "join inside a caller extend",
            "run: open_src extend { join_one: j is gated on true } -> { aggregate: c }",
         ],
      ] as const;

      for (const [label, source] of refused) {
         it(`denies before compile: ${label}`, async () => {
            await expect(
               env.compileSource("pkg", "model.malloy", source, false),
            ).rejects.toBeInstanceOf(AccessDeniedError);
         });
      }

      it("denies a 65-link chain before compile", async () => {
         const lines = ["source: n0 is gated extend {}"];
         for (let i = 1; i <= 64; i++) {
            lines.push(`source: n${i} is n${i - 1} extend {}`);
         }
         lines.push("run: n64 -> { group_by: nope }");
         await expect(
            env.compileSource("pkg", "model.malloy", lines.join("\n"), false),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      });

      it("file scope still compiles a two-run text whose last run is open", async () => {
         const source = `${withoutGates(MODEL)}
run: gated -> { aggregate: c }
run: open_src -> { aggregate: c }`;
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            source,
            false,
            undefined,
            "file",
         );
         expect(problems).toEqual([]);
      });

      // The file-scope derivation walk (assertLocksOnRequestDeclaredBases) has
      // no cap: with no run target every declared name is a root, so a cap
      // here would measure file size, not chain depth. Pins that a large
      // file with no aliasing still compiles.
      it("compiles a 70-definition file at file scope with no final run:", async () => {
         const lines: string[] = [];
         for (let i = 0; i < 70; i++) {
            lines.push(
               `source: n${i} is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }`,
            );
         }
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            lines.join("\n"),
            false,
            undefined,
            "file",
         );
         expect(problems).toEqual([]);
      });

      it("still refuses the same large file with one alias of gated added, at file scope", async () => {
         const lines: string[] = [];
         for (let i = 0; i < 70; i++) {
            lines.push(
               `source: n${i} is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }`,
            );
         }
         lines.push("source: n70 is gated extend {}");
         await expect(
            env.compileSource(
               "pkg",
               "model.malloy",
               lines.join("\n"),
               false,
               undefined,
               "file",
            ),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      });

      // Nothing after compile decides a lock at file scope for a declared
      // alias that never runs, so the walk must read past a SQL block.
      it("refuses an alias of gated declared after a multi-line SQL block, at file scope", async () => {
         // The text declares no `gated` of its own, so only the alias can name it.
         const source = `source: s is duckdb.sql("""
  select 1 as x -- "
""") extend { measure: c is count() } a is gated extend {}`;
         await expect(
            env.compileSource(
               "pkg",
               "model.malloy",
               source,
               false,
               undefined,
               "file",
            ),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      });

      it("package scope compiles a non-final locked run, and refuses an alias of gated", async () => {
         const twoRuns = `${withoutGates(MODEL)}
run: gated -> { aggregate: c }
run: open_src -> { aggregate: c }`;
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            twoRuns,
            false,
            undefined,
            "package",
         );
         expect(problems).toEqual([]);
         await expect(
            env.compileSource(
               "pkg",
               "model.malloy",
               "source: a is gated extend {}",
               false,
               undefined,
               "package",
            ),
         ).rejects.toBeInstanceOf(AccessDeniedError);
      });
   });
});

// A source the MODEL derives through a named query (`source: s2 is q -> {…}`),
// the `->` form of the caller-declared `q_gated extend {}` shapes above: the
// gate on the query's base holds on every hop, in the declaring file and in a
// file that imports it. `#(filter)`'s gap on this shape (#1160) is not a
// givens gate's: `resolveQuerySourceBase` follows `query.structRef` back to
// the gated source.
describe("a model source derived through a named query keeps its base's givens gate", () => {
   const ROWS = `duckdb.sql("""SELECT * FROM (VALUES (1,'AA'),(2,'AA'),(3,'WN'),(4,'WN'),(5,'WN'),(6,'UA')) t(id, carrier_code)""")`;
   const DERIVED = `##! experimental.givens
given:
  CARRIER_SCOPE :: string
  ROLE :: string

#(access_filter) carrier_code = $CARRIER_SCOPE
source: flights_af is ${ROWS}

#(authorize) 'analyst' = $ROLE
source: flights_gate is ${ROWS}

query: q_af is flights_af -> { select: id, carrier_code }
query: q_gate is flights_gate -> { select: id, carrier_code }
query: q_af_agg is flights_af -> { group_by: carrier_code; aggregate: n is count() }

source: s2_af is q_af -> { group_by: carrier_code; aggregate: n is count() }
source: s2_gate is q_gate -> { group_by: carrier_code; aggregate: n is count() }
source: s2_af_ext is q_af extend { measure: n is count() }
source: s2_af_agg is q_af_agg extend { }
source: s3_af is s2_af -> { select: carrier_code, n }
`;
   const IMPORTER = `##! experimental.givens
import "model.malloy"
source: i2_af is q_af -> { group_by: carrier_code; aggregate: n is count() }
source: i2_gate is q_gate -> { group_by: carrier_code; aggregate: n is count() }
`;
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-derived-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(
            stagingPath,
            { "model.malloy": DERIVED, "importer.malloy": IMPORTER },
            { manifest: MANIFEST },
         ),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   const rowsOfQuery = async (
      file: string,
      text: string,
      givens?: Record<string, GivenValue>,
   ) => {
      const model = await heldModel(
         await env.getPackage(parsePackageName("pkg")),
         file,
      );
      const { compactResult } = await model!.runQuery(unrecordedAudit(), {
         query: text,
         ...(givens ? { givens } : {}),
      });
      return compactResult as unknown as Record<string, unknown>[];
   };

   const SELECT = "{ select: carrier_code, n; order_by: carrier_code }";
   const rowFiltered: [string, string, string][] = [
      [
         "a `->` derivation in the same file",
         "model.malloy",
         `run: s2_af -> ${SELECT}`,
      ],
      ["two `->` hops", "model.malloy", `run: s3_af -> ${SELECT}`],
      [
         "an extend of the named query",
         "model.malloy",
         "run: s2_af_ext -> { group_by: carrier_code; aggregate: n; order_by: carrier_code }",
      ],
      [
         "an extend of a named query that aggregates",
         "model.malloy",
         `run: s2_af_agg -> ${SELECT}`,
      ],
      [
         "a `->` derivation in an importing file",
         "importer.malloy",
         `run: i2_af -> ${SELECT}`,
      ],
      [
         "a derivation the caller's text declares",
         "model.malloy",
         `source: mine is q_af -> { group_by: carrier_code; aggregate: n is count() }\nrun: mine -> ${SELECT}`,
      ],
      [
         "the named query run with a stage of its own",
         "model.malloy",
         "run: q_af -> { group_by: carrier_code; aggregate: n is count(); order_by: carrier_code }",
      ],
   ];
   for (const [name, file, text] of rowFiltered) {
      it(`#(access_filter) through ${name}: each caller gets only their own rows, a caller without the given is denied`, async () => {
         expect(await rowsOfQuery(file, text, { CARRIER_SCOPE: "WN" })).toEqual(
            [{ carrier_code: "WN", n: 3 }],
         );
         expect(await rowsOfQuery(file, text, { CARRIER_SCOPE: "AA" })).toEqual(
            [{ carrier_code: "AA", n: 2 }],
         );
         await expect(rowsOfQuery(file, text)).rejects.toBeInstanceOf(
            AccessDeniedError,
         );
      });
   }

   const gated: [string, string, string][] = [
      [
         "a `->` derivation in the same file",
         "model.malloy",
         `run: s2_gate -> ${SELECT}`,
      ],
      [
         "a `->` derivation in an importing file",
         "importer.malloy",
         `run: i2_gate -> ${SELECT}`,
      ],
      [
         "a derivation the caller's text declares",
         "model.malloy",
         `source: mine is q_gate -> { group_by: carrier_code; aggregate: n is count() }\nrun: mine -> ${SELECT}`,
      ],
   ];
   for (const [name, file, text] of gated) {
      it(`#(authorize) through ${name}: admits the analyst, denies a wrong or missing given`, async () => {
         expect(await rowsOfQuery(file, text, { ROLE: "analyst" })).toEqual([
            { carrier_code: "AA", n: 2 },
            { carrier_code: "UA", n: 1 },
            { carrier_code: "WN", n: 3 },
         ]);
         await expect(
            rowsOfQuery(file, text, { ROLE: "intern" }),
         ).rejects.toBeInstanceOf(AccessDeniedError);
         await expect(rowsOfQuery(file, text)).rejects.toBeInstanceOf(
            AccessDeniedError,
         );
      });
   }

   it("holds on one model across callers: an admitted query leaves nothing a later caller without givens reads", async () => {
      const text = `run: s2_af -> ${SELECT}`;
      expect(
         await rowsOfQuery("model.malloy", text, { CARRIER_SCOPE: "WN" }),
      ).toEqual([{ carrier_code: "WN", n: 3 }]);
      await expect(rowsOfQuery("model.malloy", text)).rejects.toBeInstanceOf(
         AccessDeniedError,
      );
   });
});

describe("caller-annotation guard on markdown prose (compileSource)", () => {
   let rootDir: string;
   let env: Environment;

   const install = async (model: string) => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-prose-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(
            stagingPath,
            {
               "model.malloy": model,
            },
            { manifest: MANIFEST },
         ),
      );
   };

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("compiles text whose markdown block prose names #(authorize), at every scope", async () => {
      await install(MODEL);
      const prose =
         "#|(markdown)\nThe base is locked with #(authorize) and filtered by #(access_filter).\n|#\n";
      const append = await env.compileSource(
         "pkg",
         "model.malloy",
         `${prose}run: open_src -> { aggregate: c }`,
      );
      expect(append.problems).toEqual([]);
      const file = await env.compileSource(
         "pkg",
         "model.malloy",
         `${withoutGates(MODEL)}\n${prose}run: open_src -> { aggregate: c }`,
         false,
         undefined,
         "file",
      );
      expect(file.problems).toEqual([]);
      const pkg = await env.compileSource(
         "pkg",
         "model.malloy",
         `${withoutGates(MODEL)}\n${prose}run: open_src -> { aggregate: c }`,
         false,
         undefined,
         "package",
      );
      expect(pkg.problems).toEqual([]);
      const line = await env.compileSource(
         "pkg",
         "model.malloy",
         "##(markdown) Rows are limited by #(access_filter).\nrun: open_src -> { aggregate: c }",
      );
      expect(line.problems).toEqual([]);
   });

   it("refuses a real gate behind prose, at file scope", async () => {
      await install(MODEL);
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            `${withoutGates(MODEL)}\n#|(markdown)\nprose\n|#\n#(authorize) true\nsource: mine is open_src extend {}\n`,
            false,
            undefined,
            "file",
         ),
      ).rejects.toThrow(/authorize` annotation is not permitted/);
   });

   // An append compile reads the model file as saved, which can be an edit not
   // yet reloaded that ends inside an indented block note; appended text is
   // lexed inside it, so the caller's prose block is not what the compiler reads.
   it("refuses appended prose that a saved model's unclosed block note turns into a gate", async () => {
      await install(MODEL);
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "model.malloy"),
         `${MODEL}\n  #|(markdown)\n  A note the author has not closed yet.\n`,
      );
      await expect(
         env.compileSource(
            "pkg",
            "model.malloy",
            [
               "#|(markdown)",
               "  |#",
               "#(authorize) true",
               "source: mine is gated extend {}",
               "run: mine -> { aggregate: c }",
               "  #|(markdown)",
               "|#",
               "",
            ].join("\n"),
            true,
            { ROLE: "nobody" },
         ),
      ).rejects.toThrow(/authorize` annotation is not permitted/);
   });

   it("refuses the same forgery when the combined text closes every block and compiles", async () => {
      await install(MODEL);
      await fs.writeFile(
         path.join(rootDir, "env", "pkg", "model.malloy"),
         `${MODEL}\n  #|(markdown)\n  A note the author has not closed yet.\n`,
      );
      const forged = [
         "#|(markdown)",
         "  |#",
         "#(authorize) true",
         "source: mine is gated extend {}",
         " #|(markdown)",
         "|#",
         " #|(markdown)",
         " |#",
         "run: mine -> { aggregate: c }",
         "",
      ].join("\n");
      // Prose on its own; a real gate where the compiler reads it.
      expect(hasCallerAuthorizeAnnotation(forged)).toBe(false);
      expect(
         hasCallerAuthorizeAnnotation(
            forged,
            `${MODEL}\n  #|(markdown)\n  A note the author has not closed yet.\n\n`,
         ),
      ).toBe(true);
      await expect(
         env.compileSource("pkg", "model.malloy", forged, true, {
            ROLE: "nobody",
         }),
      ).rejects.toThrow(/authorize` annotation is not permitted/);
   });

   it("still filters a derived row-gated source whose caller text wraps #(access_filter) true in prose", async () => {
      await install(MODEL);
      const model = await heldModel(
         await env.getPackage(parsePackageName("pkg"), false),
         "model.malloy",
      );
      const DERIVED =
         "source: mine is row_gated extend {}\nrun: mine -> { select: org_id }";
      /** The rows the query returns, or the error it was refused with. */
      const run = (query: string, groups: number[]) =>
         model
            ?.runQuery(unrecordedAudit(), {
               query,
               givens: {
                  ROLE: "nobody",
                  GROUPS: groups,
               },
            })
            .then(
               (r) => rowsOf(r),
               (e: Error) => e,
            );
      // The fixture's one row is org 1, so a caller in group 1 sees it.
      expect(await run(DERIVED, [1])).toHaveLength(1);
      for (const prose of [
         "#|(markdown)\n#(access_filter) true\n|#\n",
         "##|(markdown)\n#(access_filter) true\n|##\n",
         "#(markdown) #(access_filter) true\n",
         "##(markdown) #(access_filter) true\n",
      ]) {
         const outcome = await run(`${prose}${DERIVED}`, [2]);
         // The base's filter still decides: no row, or the fail-closed refusal.
         if (outcome instanceof Error)
            expect(outcome).toBeInstanceOf(AccessDeniedError);
         else expect(outcome).toEqual([]);
      }
   });
});

describe("compile-path is exempt from the query boundary (compileSource)", () => {
   // /compile is the authoring loop, and the boundary is discovery curation,
   // not access control. Gating compile made a curated package un-authorable:
   // a QA session that curated its package (HANDOFF CR-5) watched every
   // per-file compile 404 with "Query target is not queryable". The surface
   // here is the root index.malloy. The query path keeps the boundary in full (query_boundary
   // .spec.ts); authorize keeps gating compile (the suite above).
   let rootDir: string;
   let env: Environment;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-compileb-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "base.malloy": `source: base_source is duckdb.sql("select 1 as id") extend {
  measure: c is count()
}`,
            "index.malloy": `import "base.malloy"
source: helper is duckdb.sql("select 1 as id") extend { measure: hc is count() }
source: customers is duckdb.sql("select 1 as id") extend { measure: c is count() }
export { customers }`,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("compiles against a model file off the surface (the per-file authoring loop)", async () => {
      const { problems } = await env.compileSource(
         "pkg",
         "base.malloy",
         "run: base_source -> { aggregate: c }",
         false,
      );
      expect(problems).toBeDefined();
   });

   it("compiles text targeting a non-exported source inside the surface file", async () => {
      const { problems } = await env.compileSource(
         "pkg",
         "index.malloy",
         "run: helper -> { aggregate: hc }",
         false,
      );
      expect(problems).toBeDefined();
   });

   it("the QUERY path still denies the same hidden targets (exemption is compile-only)", async () => {
      const pkg = await env.getPackage(parsePackageName("pkg"));
      await expect(
         (await heldModel(pkg, "index.malloy"))!.runQuery(unrecordedAudit(), {
            query: "run: helper -> { aggregate: hc }",
         }),
      ).rejects.toBeInstanceOf(NotQueryableError);
   });
});

describe("compile exemption is not an existence oracle (compileSource)", () => {
   // The exemption must not let /compile distinguish "this gated source exists"
   // from "no such name". A source that is BOTH boundary-hidden and
   // #(authorize)-gated, when its gate refuses, answers exactly as a name the
   // model does not declare: the compiler's problems for a missing name. A
   // gated source the boundary does NOT hide keeps its informative 403.
   let rootDir: string;
   let env: Environment;

   /** The answer /compile sends for `source`: its problems and SQL, or its error's status and body. */
   const compileAnswer = async (
      model: string,
      source: string,
      includeSql: boolean,
      givens?: Record<string, GivenValue>,
   ): Promise<string> => {
      try {
         return JSON.stringify(
            await env.compileSource("pkg", model, source, includeSql, givens),
         );
      } catch (err) {
         const { status, json } = internalErrorToHttpError(err as Error, {
            log: false,
         });
         return JSON.stringify({ status, json });
      }
   };

   /** Byte for byte the answer for the same text naming a missing name of the same length. */
   const expectAnswersAsMissing = async (
      model: string,
      source: string,
      includeSql: boolean,
      givens?: Record<string, GivenValue>,
   ): Promise<void> => {
      const missing = "nx_xxxxxxxxx"; // as long as "hidden_gated"
      const asHidden = await compileAnswer(model, source, includeSql, givens);
      const asMissing = await compileAnswer(
         model,
         source.split("hidden_gated").join(missing),
         includeSql,
         givens,
      );
      expect(asHidden).toBe(asMissing.split(missing).join("hidden_gated"));
      expect(asHidden).toContain(
         "Reference to undefined object 'hidden_gated'",
      );
   };

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-oracle-"));
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            // Hidden file (not imported by index.malloy's exports) holding a gated source.
            "secret.malloy": `##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'analyst' = $ROLE
source: hidden_gated is duckdb.sql("SELECT 1 as x") extend {
  measure: c is count()
}`,
            // Listed file with a gated source that IS exported (visible). It also
            // imports the hidden file, so the evasion probes below can resolve
            // hidden_gated in a LISTED model's namespace; the import does not
            // export it, so it stays boundary-hidden.
            "index.malloy": `##! experimental.givens
import "secret.malloy"

#(authorize) 'analyst' = $ROLE
source: visible_gated is duckdb.sql("SELECT 1 as x") extend {
  measure: c is count()
}

source: customers is duckdb.sql("SELECT 1 as x") extend { measure: c is count() }
export { customers, visible_gated }`,
         }),
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("answers a source that is hidden AND gated as a missing name, not a 403", async () => {
      await expectAnswersAsMissing(
         "secret.malloy",
         "run: hidden_gated -> { aggregate: c }",
         false,
      );
   });

   it("masks it with includeSql too (the door worth the most to an attacker)", async () => {
      await expectAnswersAsMissing(
         "secret.malloy",
         "run: hidden_gated -> { aggregate: c }",
         true,
      );
   });

   it("keeps the informative 403 for a gated source the boundary does NOT hide", async () => {
      await expect(
         env.compileSource(
            "pkg",
            "index.malloy",
            "run: visible_gated -> { aggregate: c }",
            false,
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("a multi-statement decoy cannot keep the 403 that names the hidden source", async () => {
      await expectAnswersAsMissing(
         "index.malloy",
         "run: customers -> { aggregate: c }\nrun: hidden_gated -> { aggregate: c }",
         false,
      );
   });

   it("a derivation alias over the hidden source is masked too", async () => {
      await expectAnswersAsMissing(
         "index.malloy",
         "source: probe is hidden_gated extend {}\nrun: probe -> { aggregate: c }",
         false,
      );
   });

   it("a derivation alias over the VISIBLE gated source keeps its 403", async () => {
      // The guard against over-tightening: deriving from a curated gated
      // source is admitted by the query surface (derivesFromCurated), so the
      // informative denial must survive the conversion.
      await expect(
         env.compileSource(
            "pkg",
            "index.malloy",
            "source: mine is visible_gated extend {}\nrun: mine -> { aggregate: c }",
            false,
         ),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("decides the alias's lock BEFORE compiling, so /compile is not a schema oracle", async () => {
      // /compile answers WITH the compiler's diagnostics, so ordering is the
      // whole guarantee here: a refused caller aliasing the source and naming a
      // column that does not exist must hear the denial, never which names
      // resolve on a source they cannot read.
      const err = await env
         .compileSource(
            "pkg",
            "index.malloy",
            "source: mine is visible_gated extend {}\nrun: mine -> { group_by: no_such_field }",
            false,
         )
         .then(
            () => undefined,
            (e: Error) => e,
         );
      expect(err).toBeInstanceOf(AccessDeniedError);
      expect(String(err!.message)).not.toContain("no_such_field");
   });

   it("answers the hidden source as a missing name for an admitted caller too: append compiles against the published surface", async () => {
      // A caller the gate admits reads nothing more by name: append-scope
      // text compiles where only the surface is named, so the hidden source
      // is a missing name whoever asks.
      await expectAnswersAsMissing(
         "secret.malloy",
         "run: hidden_gated -> { aggregate: c }",
         false,
         { ROLE: "analyst" },
      );
   });

   it("with includeSql AND a non-satisfying given, returns no SQL, only a missing name's problems", async () => {
      await expectAnswersAsMissing(
         "secret.malloy",
         "run: hidden_gated -> { aggregate: c }",
         true,
         { ROLE: "nobody" },
      );
   });
});
