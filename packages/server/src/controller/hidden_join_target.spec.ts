// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A join to a source this caller may not see tells only what the join itself
 * wrote, and the names and types of the fields it reaches: in `get_context`
 * (listed and ranked), `GET …/models/{path}`, `GET …/entities` and the text
 * a provider is sent. The joined source may be locked for the caller, denied
 * to everyone, or not exported; the compiler copies all of it into the join.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { buildSourceSummaryInputs } from "../retrieval/index/source_summaries";
import {
   getPackageIndex,
   sourceContextKey,
} from "../retrieval/model/package_entities";
import { toSourceResults } from "../retrieval/search/response";
import { Environment } from "../service/environment/environment";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { storeServing } from "../test_helpers/get_context_join_fixture";
import {
   callPayload,
   semanticHarness,
   type SemanticHarness,
} from "../test_helpers/get_context_llm_harness";
import { pollFor } from "../test_helpers/poll";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { ModelController } from "./model.controller";
import { PackageController } from "./package.controller";
import { ReportController } from "./report.controller";

const HEAD = `##! experimental.givens
#(secure)
given: ROLES :: string[]

`;

const LOCK = "#(authorize) 'clinician' in $ROLES\n";
const DENY = "#(authorize) false\n";

/** A source that marks with its name each thing it could tell. */
function target(name: string, gate: string, documented = true): string {
   const mark = name.toUpperCase();
   return `${gate}${documented ? `#(doc) ${mark}_DOC text.\n` : ""}source: ${name} is duckdb.sql("select '${mark}_SQL' as m, 1 as id") extend {
  #(doc) ${mark}_FLD text.
  #(classification) "${name}_class"
  dimension: fld_${name} is concat(m, '${mark}_EXPR')
}

`;
}

/** The sources that join the targets, or return their fields. */
const JOINING = [
   "visits",
   "visits_more",
   "stays",
   "returned",
   "returned_more",
   "nested",
   "chained",
];
const HIDDEN_FROM_ALL = ["denied", "unlisted", "unlisted_denied"] as const;
const LOCKED = ["locked", "bare_lock", "unlisted_locked"] as const;

const TARGETS =
   HEAD +
   target("locked", LOCK) +
   target("bare_lock", LOCK, false) +
   target("denied", DENY) +
   target("unlisted", "") +
   target("unlisted_denied", DENY) +
   target("unlisted_locked", LOCK) +
   target("open_one", "");

const VISITS = `##! experimental.givens
import "targets.malloy"
import { renamed is locked } from "targets.malloy"

#(doc) Visits of patients.
source: visits is duckdb.sql("select 1 as id") extend {
  join_one: j_locked is locked on j_locked.id = id
  join_one: j_renamed is renamed on j_renamed.id = id
  join_one: j_bare is bare_lock on j_bare.id = id
  join_one: j_denied is denied on j_denied.id = id
  join_one: j_unlisted is unlisted on j_unlisted.id = id
  join_one: j_unlisted_denied is unlisted_denied on j_unlisted_denied.id = id
  join_one: j_unlisted_locked is unlisted_locked on j_unlisted_locked.id = id
  join_one: j_open is open_one on j_open.id = id
  #(doc) Words of the join.
  join_one: j_own is locked on j_own.id = id
  join_one: j_extended is locked extend { dimension: more is 1 } on j_extended.id = id
  view: by_hidden is {
    group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted, j_open.fld_open_one
    nest: inner_rows is { group_by: j_locked.fld_locked, j_denied.fld_denied }
  }
  view: in_stages is {
    group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted
  } -> { aggregate: c is count() }
  view: nest_in_stages is {
    nest: nn is { group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted }
  } -> { group_by: nn.fld_locked, nn.fld_denied }
  view: by_star is { select: j_locked.*, j_denied.fld_denied }
  join_one: j_query is locked -> { select: id, fld_locked } on j_query.id = id
}

source: stays is duckdb.sql("select 1 as id") extend {
  join_one: visit is visits on visit.id = id
}

source: visits_more is visits extend { dimension: q is 1 }

source: returned is visits -> {
  group_by:
    j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted
    #(doc) Words of the query.
    mine is j_locked.id
}
source: returned_more is returned extend { dimension: q is 1 }
query: asked is visits -> { group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted }

source: nested is visits -> {
  group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted
  nest: nn is { group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted }
} extend {
  dimension:
    flat_locked is fld_locked
    flat_denied is fld_denied
    flat_unlisted is fld_unlisted
    flatter is flat_denied
    inner_locked is nn.fld_locked
    inner_denied is nn.fld_denied
    inner_unlisted is nn.fld_unlisted
}
source: chained is duckdb.sql("select 1 as id") extend {
  join_one: k is nested on k.fld_denied = 'x'
  dimension:
    k_locked is k.fld_locked
    k_denied is k.fld_denied
    k_unlisted is k.fld_unlisted
    k_flat is k.flat_denied
    k_more is k_denied
    #(doc) Words of the dimension.
    k_own is k.fld_denied
}
query: own_join is duckdb.sql("select 1 as id") -> {
  extend: {
    join_one: l is locked on l.id = id
    join_one: d is denied on d.id = id
    join_one: u is unlisted on u.id = id
  }
  group_by: l.fld_locked, d.fld_denied, u.fld_unlisted
}
source: copies is duckdb.sql("select 1 as id") extend {
  join_one: j_locked is locked on j_locked.id = id
  dimension: copied is j_locked.fld_locked
}
`;

const INDEX = `import "targets.malloy"
import "visits.malloy"
export { locked, bare_lock, denied, open_one, visits, visits_more, stays, returned, returned_more, nested, chained, asked, own_join, copies }
run: visits -> { group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted }
`;

const RETURNS =
   "{ group_by: j_locked.fld_locked, j_denied.fld_denied, j_unlisted.fld_unlisted }";
/** Every route by which a notebook names a target: an import, a source, a run. */
const NOTEBOOK = `>>>malloy
##! experimental.givens
import "targets.malloy"
import "visits.malloy"
>>>malloy
source: here is visits extend { view: again is ${RETURNS} }
source: on_denied is denied extend { dimension: q is 1 }
query: named_denied is denied -> { group_by: fld_denied }
query: named is visits -> ${RETURNS}
>>>malloy
run: visits -> ${RETURNS}
>>>malloy
run: denied -> { group_by: fld_denied }
>>>malloy
run: denied extend { dimension: q is 1 } -> { group_by: fld_denied, q }
>>>malloy
run: here -> again
`;
/** Sources that cells declare, which no file of the package does. */
const CELLS = `>>>malloy
##! experimental.givens
import "targets.malloy"
#(doc) Words of raw.
source: raw is duckdb.sql("select 1 as id") extend {
  #(doc) Words of raw.
  dimension: own is id + 1
}
source: on_open is open_one extend { dimension: q is 1 }
source: joins_denied is duckdb.sql("select 1 as id") extend {
  join_one: j is denied on j.id = id
}
source: on_denied is denied extend { dimension: q is 1 }
source: over_denied is denied -> { group_by: fld_denied }
>>>malloy
source: joins_raw is duckdb.sql("select 1 as id") extend {
  join_one: r is raw on r.id = id
}
run: raw -> { group_by: own }
>>>malloy
run: on_denied -> { group_by: fld_denied }
>>>malloy
run: joins_raw -> { group_by: r.own }
`;
const REPORT = `##! experimental.givens
## artifact { layout="grid" title="Fields" tiles=["visits -> by_hidden", "visits -> { group_by: j_denied.fld_denied }"] }
import "visits.malloy"
import "targets.malloy"
`;

const FLAT = `${HEAD}${target("locked", LOCK)}${target("denied", DENY)}source: visits is duckdb.sql("select 1 as id") extend {
  join_one: j_locked is locked on j_locked.id = id
  join_one: j_denied is denied on j_denied.id = id
  #(doc) Words of the join.
  join_one: j_own is locked on j_own.id = id
}
`;

/** A source that lists the classes it may expose, over a target no one sees. */
const CARRYING = `import "targets.malloy"
import "carrying.malloy"
export { carrying }
`;
const ID = `
    #(classification) "none"
    id is raw_id`;
const CARRYING_SOURCE = `import "targets.malloy"
#(carries) ["unlisted_class", "none"]
source: carrying is duckdb.sql("select 1 as raw_id") -> {
  group_by:${ID}
} extend {
  join_one: j_unlisted is unlisted on j_unlisted.id = id
}
`;
const CARRIED_TARGET = `#(doc) UNLISTED_DOC text.
source: unlisted is duckdb.sql("select 'UNLISTED_SQL' as m, 1 as raw_id") -> {
  group_by:${ID}
    #(doc) UNLISTED_FLD text.
    #(classification) "unlisted_class"
    fld_unlisted is concat(m, 'UNLISTED_EXPR')
}
`;

/** What `answer` tells of each target, as `name:what`. */
function told(answer: unknown): string[] {
   const text = JSON.stringify(answer);
   const names = [...HIDDEN_FROM_ALL, ...LOCKED, "open_one"];
   return names
      .flatMap((name) => [
         ...["DOC", "FLD", "SQL", "EXPR"].flatMap((what) =>
            text.includes(`${name.toUpperCase()}_${what}`)
               ? [`${name}:${what}`]
               : [],
         ),
         ...(new RegExp(`\\b${name}_class\\b`).test(text)
            ? [`${name}:class`]
            : []),
         ...(new RegExp(`\\b${name}\\b`).test(text) ? [`${name}:name`] : []),
      ])
      .concat(text.includes("#(authorize)") ? ["gate"] : [])
      .concat(text.includes("targets.malloy") ? ["file"] : []);
}

const of = (names: readonly string[], all: string[]) =>
   all.filter((t) => names.includes(t.split(":")[0]));

const hiddenTo = (role: string) =>
   role === "clinician" ? HIDDEN_FROM_ALL : [...HIDDEN_FROM_ALL, ...LOCKED];

let root: string;
let env: Environment;
let harness: SemanticHarness;
let models: ModelController;
let packages: PackageController;
let reports: ReportController;

beforeAll(async () => {
   harness = await semanticHarness();
   harness.reset();
   root = await fs.realpath(
      await fs.mkdtemp(path.join(os.tmpdir(), "publisher-hidden-join-")),
   );
   const envPath = path.join(root, "env");
   writePackageFiles(
      path.join(envPath, "pkg"),
      {
         "targets.malloy": TARGETS,
         "visits.malloy": VISITS,
         "index.malloy": INDEX,
         "nb.malloynb": NOTEBOOK,
         "cells.malloynb": CELLS,
         "rep.malloy": REPORT,
      },
      { manifest: { name: "pkg" } },
   );
   writePackageFiles(
      path.join(envPath, "flat"),
      {
         "m.malloy": FLAT,
         "targets.malloy": TARGETS,
         "visits.malloy": VISITS,
         "nb.malloynb": NOTEBOOK,
         "cells.malloynb": CELLS,
         "rep.malloy": REPORT,
      },
      { manifest: { name: "flat" } },
   );
   writePackageFiles(
      path.join(envPath, "carrying"),
      {
         "targets.malloy": CARRIED_TARGET,
         "carrying.malloy": CARRYING_SOURCE,
         "index.malloy": CARRYING,
      },
      { manifest: { name: "carrying" } },
   );
   env = await Environment.create("env", envPath, []);
   await env.addPackage("carrying");
   await env.addPackage("pkg");
   await env.addPackage("flat");
   const store = fakeOf<PackageLookup>({
      getEnvironment: async () => env,
   } as never);
   models = new ModelController(store);
   reports = new ReportController(store as never);
   packages = new PackageController(
      store as never,
      testRetrieval(store as never),
   );
});

afterAll(async () => {
   await harness.close();
   await env.closeAllConnections().catch(() => {});
   await fs.rm(root, { recursive: true, force: true });
});

async function context(
   pkg: string,
   role: string | undefined,
   search_targets?: Record<string, unknown>[],
   source?: string,
) {
   const handler = harness.handlerFor(await env.getPackage(pkg as never));
   const answers: Record<string, unknown>[] = [];
   let from: Record<string, unknown> | undefined = {};
   while (from) {
      const { payload } = await pollFor(
         () =>
            callPayload(handler, {
               search_targets,
               scopes: [
                  {
                     environment: "env",
                     package: pkg,
                     ...(source && { source }),
                  },
               ],
               ...(role && { givens: { ROLES: [role] } }),
               include_code: true,
               ...from,
            }),
         (out) => out.payload.retrieval !== "indexing" || out.isError,
         20_000,
      );
      expect(payload.error).toBeUndefined();
      if (search_targets?.some((t) => "search_text" in t)) {
         expect(payload.ranking).not.toBe("none");
         expect(payload.retrieval).toBe("semantic");
      }
      answers.push(...payload.sources);
      const { next_offset: offset, next_entity_offset: entity_offset } =
         payload;
      from =
         offset !== undefined
            ? { offset }
            : entity_offset !== undefined
              ? { entity_offset }
              : undefined;
   }
   return answers;
}

const LISTED = [
   { target_type: "source" },
   { target_type: "join" },
   { target_type: "dimension" },
];
const RANKED = [
   { target_type: "source", search_text: "visits of patients" },
   { target_type: "join", search_text: "text of the join" },
   { target_type: "dimension", search_text: "fld text" },
];

/**
 * What the cards tell, without the class of a field the source itself has: a
 * returned field is classified by what it reads, and that is a fact of it
 * (docs/classification.md).
 */
const toldByCards = (cards: Record<string, unknown>[]) =>
   told(
      cards.map(({ entities, ...card }) => ({
         ...card,
         entities: (entities as Record<string, unknown>[] | undefined)?.map(
            ({
               classifications,
               classification_inputs: inputs,
               join_path,
               ...entity
            }) => ({
               ...entity,
               join_path,
               // `k` joins a source that is shown, whose own fields these are.
               ...(join_path !== undefined &&
                  join_path !== "k" && { classifications }),
               inputs: (inputs as { field: string }[] | undefined)?.filter(
                  ({ field }) => /^(j_|visit\.)/.test(field),
               ),
            }),
         ),
      })),
   );

/** The cards of the sources that join, without those of the targets. */
const joining = (cards: Record<string, unknown>[]) =>
   cards.filter((card) =>
      JOINING.includes(
         (card.source_info as { resource_id: { source: string } }).resource_id
            .source,
      ),
   );

describe("get_context, of a join to a hidden source", () => {
   for (const role of ["billing", "clinician"]) {
      for (const [how, targets] of [
         ["listed", LISTED],
         ["ranked", RANKED],
      ] as const) {
         it(`tells a ${role} nothing of it (${how})`, async () => {
            const cards = joining(await context("pkg", role, [...targets]));
            expect(cards.length).toBeGreaterThan(0);
            expect(of(hiddenTo(role), toldByCards(cards))).toEqual([]);
            if (role === "billing")
               expect(toldByCards(cards)).not.toContain("gate");
         });
      }

      it(`tells a ${role} nothing of it through its source's own field list`, async () => {
         for (const source of JOINING) {
            const cards = await context("pkg", role, undefined, source);
            expect(cards.length).toBeGreaterThan(0);
            expect(of(hiddenTo(role), toldByCards(cards))).toEqual([]);
         }
      });
   }

   it("keeps what the join wrote, and the names and types of its fields", async () => {
      const text = JSON.stringify(
         await context("pkg", "billing", undefined, "visits"),
      );
      expect(text).toContain("Words of the join.");
      for (const name of [...HIDDEN_FROM_ALL, ...LOCKED]) {
         expect(text).toContain(`fld_${name}`);
      }
   });

   it("tells a caller who passes the lock what it told before", async () => {
      const all = told(joining(await context("pkg", "clinician", LISTED)));
      expect(all).toContain("locked:DOC");
      expect(all).toContain("locked:FLD");
      expect(all).toContain("locked:name");
      expect(all).toContain("open_one:DOC");
   });

   it("gives a field that copies one of its fields no doc, and keeps its class", async () => {
      // The class is a fact of the field itself, which this caller can query.
      const text = JSON.stringify(
         await context("pkg", "billing", undefined, "copies"),
      );
      expect(text).not.toContain("LOCKED_FLD");
      expect(text).toContain("locked_class");
      const open = await context("pkg", "clinician", undefined, "copies");
      expect(JSON.stringify(open)).toContain("LOCKED_FLD");
   });

   it("holds in a package that lists no files", async () => {
      const cards = joining(await context("flat", "billing", LISTED));
      expect(of(["locked", "denied"], toldByCards(cards))).toEqual([]);
   });
});

describe("GET model, of a join to a hidden source", () => {
   type Read = Awaited<ReturnType<ModelController["getModel"]>>;
   const read = async (pkg: string, file: string, role?: string) => {
      const answer = await models.getModel("env", pkg, file, {
         ...(role && { givens: { ROLES: [role] } }),
      } as never);
      const { modelDef, modelInfo, sourceInfos } = answer as Read & {
         modelDef?: string;
      };
      return { modelDef, modelInfo, sourceInfos };
   };
   /** What the joining sources tell, apart from the targets' own entries. */
   const ofVisits = ({
      modelDef,
      modelInfo,
      sourceInfos,
   }: Awaited<ReturnType<typeof read>>) => {
      const def = JSON.parse(modelDef!);
      const pick = (items: string[] | undefined) =>
         (items ?? []).filter((info) =>
            JOINING.includes(JSON.parse(info).name),
         );
      const info = JSON.parse(modelInfo as string) as {
         entries: { name: string }[];
      };
      return {
         modelDef: [...JOINING, "asked", "own_join"].map(
            (name) => def.contents[name],
         ),
         modelInfo: pick(info.entries.map((entry) => JSON.stringify(entry))),
         sourceInfos: pick(sourceInfos),
      };
   };

   it("tells a caller who is locked out nothing of it, anywhere", async () => {
      const answer = await read("pkg", "index.malloy", "billing");
      expect(of(hiddenTo("billing"), told(answer))).toEqual([]);
      expect(told(answer)).not.toContain("gate");
   });

   it("tells a caller who passes the lock nothing of the rest", async () => {
      const answer = ofVisits(await read("pkg", "index.malloy", "clinician"));
      expect(of(HIDDEN_FROM_ALL, told(answer))).toEqual([]);
      for (const part of [
         answer.modelDef,
         answer.modelInfo,
         answer.sourceInfos,
      ]) {
         expect(told(part)).toContain("locked:DOC");
         expect(told(part)).toContain("open_one:DOC");
      }
   });

   it("without givens still cuts what is denied to everyone or not exported", async () => {
      const answer = ofVisits(await read("pkg", "index.malloy"));
      expect(of(HIDDEN_FROM_ALL, told(answer))).toEqual([]);
   });

   it("holds in a package that lists no files", async () => {
      const billing = await read("flat", "m.malloy", "billing");
      expect(of(["locked", "denied"], told(billing))).toEqual([]);
      expect(told(billing)).not.toContain("gate");
      const open = ofVisits(await read("flat", "m.malloy", "clinician"));
      expect(of(["denied"], told(open))).toEqual([]);
      expect(told(open.sourceInfos)).toContain("locked:DOC");
   });

   it("keeps what the join wrote, and the names and types of its fields", async () => {
      const { modelDef, sourceInfos } = await read(
         "pkg",
         "index.malloy",
         "billing",
      );
      const inDef = JSON.parse(modelDef!).contents.visits.fields.find(
         (f: { name?: string; as?: string }) => (f.as ?? f.name) === "j_own",
      );
      expect(inDef.annotations).toEqual({
         notes: [
            expect.objectContaining({ text: "#(doc) Words of the join.\n" }),
         ],
      });
      const visits = JSON.parse(
         sourceInfos!.find((info) => JSON.parse(info).name === "visits")!,
      );
      const join = (name: string) =>
         visits.schema.fields.find((f: { name: string }) => f.name === name);
      expect(join("j_own")).toMatchObject({
         kind: "join",
         relationship: "one",
         annotations: [{ value: "#(doc) Words of the join.\n" }],
      });
      expect(join("j_denied")).toEqual({
         kind: "join",
         name: "j_denied",
         relationship: "one",
         schema: {
            fields: expect.arrayContaining([
               {
                  kind: "dimension",
                  name: "fld_denied",
                  type: { kind: "string_type" },
               },
            ]),
         },
      });
   });
});

describe("GET entities, of a join to a hidden source", () => {
   const read = async (pkg: string, all = false) =>
      packages.getPackageEntities("env", pkg, undefined, all);

   it("tells nothing of one denied to everyone or not exported", async () => {
      const answer = await read("pkg");
      const rows = {
         fields: answer.flatMap(({ fields }) => fields ?? []),
         sources: answer.flatMap(({ sources }) => sources ?? []),
         schemas: answer.flatMap(({ sourceSchemas }) => sourceSchemas ?? []),
      };
      expect(rows.fields.length).toBeGreaterThan(0);
      for (const part of Object.values(rows)) {
         expect(
            of([...HIDDEN_FROM_ALL, "unlisted_locked"], told(part)),
         ).toEqual([]);
         // There is no caller here to be locked out.
         expect(JSON.stringify(part)).toContain("LOCKED_DOC");
      }
      const { schemas } = rows;
      const visits = schemas.find(({ name }) => name === "visits")!;
      expect(
         visits.fields.find(({ name }) => name === "j_denied"),
      ).toMatchObject({
         kind: "join",
         fields: expect.arrayContaining([
            { kind: "dimension", name: "fld_denied", type: "string" },
         ]),
      });
   });

   it("holds in a package that lists no files", async () => {
      expect(of(["denied"], told(await read("flat")))).toEqual([]);
   });

   it("still answers all of it to a host that asks for what is hidden", async () => {
      const all = told(await read("pkg", true));
      for (const name of HIDDEN_FROM_ALL) expect(all).toContain(`${name}:DOC`);
   });
});

describe("the report reads, of a hidden source", () => {
   for (const pkg of ["pkg", "flat"]) {
      // `flat` lists no files, so it hides only what is denied.
      const hidden =
         pkg === "pkg"
            ? HIDDEN_FROM_ALL
            : (["denied", "unlisted_denied"] as const);

      it(`tell nothing of it, or of a join to it (${pkg})`, async () => {
         for (const file of ["nb.malloynb", "rep.malloy"]) {
            const report = await reports.getReport("env", pkg, file);
            expect(report.error).toBeUndefined();
            const { notebook, ...manifest } = report;
            const parts = {
               manifest,
               ...(notebook && {
                  ...notebook,
                  // The author's own text, which the file's readers see.
                  notebookCells: notebook.notebookCells?.map(
                     ({ text: _, runQuery: _run, ...cell }) => cell,
                  ),
               }),
            };
            for (const [part, value] of Object.entries(parts)) {
               expect([part, ...of(hidden, told(value ?? null))]).toEqual([
                  part,
               ]);
            }
         }
         expect(told(await reports.listReports("env", pkg))).toEqual([]);
      });
   }
});

describe("the report read, of a source that a cell declares", () => {
   for (const pkg of ["pkg", "flat"]) {
      it(`shows it as it is, with its joins cut (${pkg})`, async () => {
         const { notebook, error } = await reports.getReport(
            "env",
            pkg,
            "cells.malloynb",
         );
         expect(error).toBeUndefined();
         const cells = notebook!.notebookCells!;
         const declared = new Map(
            cells
               .flatMap(({ newSources }) => newSources ?? [])
               .map((text) => [JSON.parse(text).name as string, text]),
         );
         // Under a surface a cell's own sources are not listed, as before.
         const listed =
            pkg === "flat"
               ? ["raw", "on_open", "joins_denied", "joins_raw"]
               : [];
         for (const name of [...listed, "on_denied", "over_denied"]) {
            expect([name, declared.has(name)]).toEqual([
               name,
               listed.includes(name),
            ]);
         }
         expect(
            notebook!
               .sources!.map(({ name }) => name!)
               .filter((name) => /^(raw|on_|joins_|over_)/.test(name)),
         ).toEqual(listed);
         const runs = cells.filter(({ queryInfo }) => queryInfo);
         expect(runs.length).toBe(pkg === "flat" ? 2 : 0);
         if (pkg === "flat") {
            expect(declared.get("on_open")).toContain("OPEN_ONE_FLD");
            expect(declared.get("joins_raw")).toContain("Words of raw.");
            expect(declared.get("joins_denied")).toContain("fld_denied");
            expect(
               JSON.parse(notebook!.modelInfo!).anonymous_queries,
            ).toHaveLength(1);
         }
         expect(of(["denied"], told([...declared.values()]))).toEqual([]);
      });
   }
});

describe("the text a provider is sent, of a join to a hidden source", () => {
   it("tells nothing of one denied to everyone, and keeps the docs of one not exported", async () => {
      const pkg = await env.getPackage("pkg" as never);
      const index = await getPackageIndex(
         new WeakMap(),
         storeServing(pkg as never),
         "env",
         "pkg",
      );
      const sent = [
         ...[...index.byId.values()].map(({ name, embedDoc }) => [
            name,
            embedDoc,
         ]),
         ...buildSourceSummaryInputs(index.directEntities).map(
            ({ prompt }) => prompt,
         ),
      ];
      expect(of(["denied", "unlisted_denied"], told(sent))).toEqual([]);
      // docs/configuration.md: the docs of a joined field are sent.
      expect(told(sent)).toContain("unlisted:FLD");
   });
});

describe("a source with #(carries), joined to one that is not exported", () => {
   it("tells nothing of it, and still counts its classes in the summary", async () => {
      const cards = await context("carrying", undefined, undefined, "carrying");
      const model = await models.getModel("env", "carrying", "index.malloy");
      const entities = await packages.getPackageEntities("env", "carrying");
      for (const answer of [
         cards,
         model.modelInfo,
         model.sourceInfos,
         entities,
      ]) {
         const text = JSON.stringify(answer);
         expect(text).toContain("fld_unlisted");
         // The list names the class itself: it is the joining source's own.
         expect(of(["unlisted"], told(answer))).toEqual(
            text.includes("#(carries)") ? ["unlisted:class"] : [],
         );
      }
      const pkg = await env.getPackage("carrying" as never);
      expect(pkg.getClassificationSummary()?.sources).toEqual([
         expect.objectContaining({
            name: "carrying",
            classCounts: { none: 2, unlisted_class: 1 },
         }),
      ]);
   });
});

describe("a stored summary of a source, written from what it joins", () => {
   it("is left out for a caller locked out of one of those", async () => {
      const pkg = await env.getPackage("pkg" as never);
      const index = await getPackageIndex(
         new WeakMap(),
         storeServing(pkg as never),
         "env",
         "pkg",
      );
      const key = sourceContextKey("index.malloy", "stays");
      const row = [...index.byId.values()].find(
         (e) => e.kind === "source" && e.name === "stays",
      )!;
      const lineFor = (dropped: string[]) =>
         toSourceResults(
            [{ ...row, environmentName: "env", packageName: "pkg" }],
            index.sourceContext,
            "env",
            "pkg",
            new Map(),
            false,
            new Set([...index.droppedSources, ...dropped]),
            {
               stored: new Map([
                  [
                     key,
                     { summary: "Of LOCKED_DOC.", oneLineSummary: "LOCKED" },
                  ],
               ]),
               full: new Set([key]),
            },
         )[0].source_info.one_line_summary;
      expect(lineFor([])).toBe("LOCKED");
      expect(
         lineFor([sourceContextKey("index.malloy", "locked")]),
      ).toBeUndefined();
   });
});
