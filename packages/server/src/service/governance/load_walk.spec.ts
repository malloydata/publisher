// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load runs three checks of the whole model only where one walk
 * (`./load_walk.ts`) finds something for them. This spec holds the load to
 * the outcome of the three checks run on every model, word for word:
 * `everyCheck` is that order of checks, kept here with the tag check's own
 * walk as it was.
 *
 * The models are the gate-shape fixtures and one of this spec's own. Each has
 * a fault written into its text, or planted at a random object of what it
 * compiles to, so the walk is asked about places no author's text reaches.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
   type ModelDef,
   type ModelMaterializer,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   GATE_WALK_PACKAGES,
   inlineRows,
} from "../../test_helpers/gate_shape_fixtures";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   assertModelTagCopies,
   MAX_COPIED_NODES,
} from "../core/annotations/tag_copies";
import { extractCheckedModel } from "../model/model_load_checks";
import { MAX_RETIRED_ROUTE_WALK_DEPTH } from "./authorize_grammar";
import {
   assertNoRetiredRouteMarkers,
   collectRetiredRouteMarkers,
} from "./gate_classification";
import { walkForLoadChecks } from "./load_walk";
import { assertNoSqlEmbedsOfGatedSources } from "./sql_embed_gates";

type Obj = Record<string, unknown>;
type Files = Record<string, string>;

const isObj = (value: unknown): value is Obj =>
   typeof value === "object" && value !== null;

/** One line whose tag makes more copies than a tag may hold. */
const TAG_PAST_BOUND = `# base { ${Array.from({ length: 99 }, (_, i) => `k${i}`).join(" ")} } ${Array.from({ length: MAX_COPIED_NODES / 100 + 1 }, (_, i) => `c${i} := $base`).join(" ")}\n`;

let duckdb: DuckDBConnection;
beforeAll(() => {
   duckdb = new DuckDBConnection("duckdb", ":memory:");
});
afterAll(async () => {
   await duckdb.close();
});

function runtimeOver(files: Files): Runtime {
   return new Runtime({
      urlReader: new InMemoryURLReader(
         new Map(
            Object.entries(files).map(([name, text]) => [
               testFileURL("load-walk", name),
               text,
            ]),
         ),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
}

const load = (files: Files, entry: string): ModelMaterializer =>
   runtimeOver(files).loadModel(new URL(testFileURL("load-walk", entry)));

/** `run`'s refusal, or "loads". */
async function outcome(run: () => unknown): Promise<string> {
   try {
      await run();
      return "loads";
   } catch (error) {
      const { name, message } = error as Error;
      return `${name}: ${message}`;
   }
}

/** The outcome of the three checks, each run on the whole model. */
async function everyCheck(materializer: ModelMaterializer): Promise<string> {
   const { _modelDef: modelDef, modelAnnotations } =
      await materializer.getModel();
   return outcome(() => {
      assertModelTagCopies(modelAnnotations, everyAnnotations(modelDef));
      assertNoRetiredRouteMarkers(
         collectRetiredRouteMarkers(modelDef, modelAnnotations.texts()),
      );
      assertNoSqlEmbedsOfGatedSources(modelDef);
   });
}

/** The `annotations` the tag check read when it walked the model itself. */
function everyAnnotations(modelDef: ModelDef): object[] {
   const found: object[] = [];
   const seen = new Set<object>();
   const left: unknown[] = [modelDef];
   while (left.length > 0) {
      const next = left.pop();
      if (typeof next !== "object" || next === null || seen.has(next)) continue;
      seen.add(next);
      for (const [key, value] of Object.entries(next)) {
         if (key !== "annotations") left.push(value);
         else if (value) found.push(value);
      }
   }
   return found;
}

const theLoad = (materializer: ModelMaterializer): Promise<string> =>
   outcome(async () =>
      extractCheckedModel(
         materializer,
         await materializer.getModel(),
         undefined,
         { recordMetrics: false },
      ),
   );

const ROWS = inlineRows(
   "select * from (values (1, 'o1'), (2, 'o2')) as t(id, org_id)",
);

/** How a source of the entry file comes to hold `base` of another file. */
const SHAPES: Record<string, string> = {
   imported: `import { shape is base } from "base.malloy"`,
   inherited: `import "base.malloy"
# bar_chart
source: shape is base extend { }`,
   extended: `import "base.malloy"
source: shape is base extend { measure: n is count() }`,
   renamed: `import "base.malloy"
source: shape is base extend { rename: org is org_id }`,
   joined: `import "base.malloy"
source: shape is ${ROWS} extend { join_one: b is base on b.id = id }`,
   derived: `import "base.malloy"
source: shape is base -> { group_by: id, org_id }`,
   "imported twice over": `import { shape is mid } from "mid.malloy"`,
};

interface Fault {
   model?: string;
   source?: string;
   field?: string;
   /** After the shape, in the entry file. */
   entry?: string;
}

function shaped(shape: string, fault: Fault = {}): Files {
   const flags = "##! experimental.givens\n";
   return {
      "base.malloy": `${flags}${fault.model ?? ""}given: ROLES :: string[]
given: ORGS :: string[]

#(authorize) 'admin' in $ROLES
#(access_filter) org_id in $ORGS
${fault.source ?? ""}source: base is ${ROWS} extend {
  dimension:
${fault.field ?? ""}    twice is id * 2
}
`,
      "mid.malloy": `import "base.malloy"\nsource: mid is base extend { }\n`,
      "entry.malloy": `${flags}${SHAPES[shape]}\n${fault.entry ?? ""}`,
   };
}

const FAULTS: Record<string, Fault> = {
   "a tag past the bound on the model": {
      model: TAG_PAST_BOUND.replace("#", "##"),
   },
   "a tag past the bound on the source": { source: TAG_PAST_BOUND },
   "a tag past the bound on a field": { field: TAG_PAST_BOUND },
   "a retired route on the model": { model: "##(partition) org_id\n" },
   "a retired route on the source": { source: "#(partition) org_id\n" },
   "a retired route on a field": { field: "#(partition) org_id\n" },
   "a retired route in a block note": {
      source: "#|(partition)\norg_id\n|#\n",
   },
   "a sql() embed": {
      entry: `source: e is duckdb.sql("""select * from (%{ shape -> { select: id } })""")\n`,
   },
   "a sql() embed in a run": {
      entry: `run: duckdb.sql("""select * from (%{ shape -> { select: id } })""") -> { select: * }\n`,
   },
   "a tag past the bound, a retired route and an embed": {
      source: `#(partition) org_id\n${TAG_PAST_BOUND}`,
      entry: `source: e is duckdb.sql("""select * from (%{ shape -> { select: id } })""")\n`,
   },
   "a retired route and an embed": {
      field: "#(partition) org_id\n",
      entry: `source: e is duckdb.sql("""select * from (%{ shape -> { select: id } })""")\n`,
   },
};

/** No fault: a source that joins a gated one has no gate of its own. */
const LOADS = new Set([
   "joined, a sql() embed",
   "joined, a sql() embed in a run",
]);

describe("a fault in a model's text", () => {
   for (const shape of Object.keys(SHAPES)) {
      it(`asks for nothing without one: ${shape}`, async () => {
         const materializer = load(shaped(shape), "entry.malloy");
         const model = await materializer.getModel();
         const walk = walkForLoadChecks(model._modelDef);
         expect(walk.retiredRoute).toBe(false);
         expect(walk.sqlEmbed).toBe(false);
         expect(await everyCheck(materializer)).toBe("loads");
         expect(await theLoad(materializer)).toBe("loads");
      });

      for (const [name, fault] of Object.entries(FAULTS)) {
         it(`is refused as before: ${shape}, ${name}`, async () => {
            const materializer = load(shaped(shape, fault), "entry.malloy");
            const before = await everyCheck(materializer);
            expect(await theLoad(materializer)).toBe(before);
            expect(before === "loads").toBe(LOADS.has(`${shape}, ${name}`));
         });
      }
   }
});

/** A fixed sequence of numbers below `n`, so a failure can be run again. */
function sequence(seed: number): (n: number) => number {
   let state = seed;
   return (n) => (state = (state * 48271) % 2147483647) % n;
}

/**
 * Every object of `modelDef` a fault can be planted on: no array, and no map,
 * whose every value the rest of the load reads as an entry. `inNotes` counts
 * those inside `annotations` too.
 */
function objectsOf(modelDef: ModelDef, inNotes: boolean): Obj[] {
   const seen = new Set<object>();
   const left: object[] = [modelDef];
   for (let next = left.pop(); next !== undefined; next = left.pop()) {
      if (seen.has(next)) continue;
      seen.add(next);
      for (const [key, value] of Object.entries(next)) {
         if (isObj(value) && (inNotes || key !== "annotations")) {
            left.push(value);
         }
      }
   }
   return [...seen].filter(
      (node) => !Array.isArray(node) && !Object.values(node).every(isObj),
   ) as Obj[];
}

const AT = {
   url: "x",
   range: {
      start: { line: 0, character: 0 },
      end: { line: 0, character: 0 },
   },
};

/** Adds `text` to the notes of `node`, or to notes that it inherits. */
function plantNote(node: Obj, text: string, slot: string, inherited: boolean) {
   const held = (node.annotations ?? {}) as Obj;
   const notes = [...((held[slot] as unknown[]) ?? []), { text, at: AT }];
   node.annotations = inherited
      ? { inherits: { ...held, [slot]: notes } }
      : { ...held, [slot]: notes };
}

const PLANTS = ["tag", "retired route", "sql() embed"] as const;

function plant(
   kind: (typeof PLANTS)[number],
   modelDef: ModelDef,
   random: (n: number) => number,
): void {
   // A note holds no `annotations` of its own to plant a tag in.
   const objects = objectsOf(modelDef, kind !== "tag");
   const node = objects[random(objects.length)];
   const slot = ["notes", "blockNotes"][random(2)];
   const inherited = random(2) === 1;
   if (kind === "tag") {
      plantNote(node, TAG_PAST_BOUND, slot, inherited);
   } else if (kind === "retired route") {
      const text = ["#(partition) a", "#[partition] a", "#|(partition)\na\n"];
      plantNote(node, text[random(text.length)], slot, inherited);
   } else {
      const sources = Object.values(modelDef.contents);
      node.planted = {
         type: "sql_select",
         name: "planted",
         fields: [],
         selectSegments: [
            { sql: "select * from " },
            random(3) === 0
               ? 7
               : {
                    type: "query",
                    structRef: sources[random(sources.length)],
                    pipeline: [],
                 },
         ],
      };
   }
}

describe("a fault planted in a compiled model", () => {
   const PER_MODEL = 96;
   const models: { name: string; files: Files; entry: string }[] = [
      { name: "inheritance matrix", entry: "matrix.malloy" },
      { name: "gated import chain", entry: "bridge.malloy" },
      { name: "imported scalar given", entry: "placements.malloy" },
      { name: "index givens", entry: "index.malloy" },
   ].map(({ name, entry }) => ({
      name,
      entry,
      files: GATE_WALK_PACKAGES.find((pkg) => pkg.name === name)!.files(),
   }));
   for (const shape of Object.keys(SHAPES).slice(0, 6)) {
      models.push({ name: shape, entry: "entry.malloy", files: shaped(shape) });
   }

   models.forEach(({ name, files, entry }, index) => {
      it(
         `is refused as before, wherever it sits: ${name}`,
         async () => {
            const compiled = await load(files, entry).getModel();
            const random = sequence(7 + index);
            const refused = { tag: 0, "retired route": 0, "sql() embed": 0 };
            for (let i = 0; i < PER_MODEL; i++) {
               const kind = PLANTS[i % PLANTS.length];
               const modelDef = structuredClone(compiled._modelDef);
               plant(kind, modelDef, random);
               const materializer =
                  runtimeOver(files)._loadModelFromModelDef(modelDef);
               const before = await everyCheck(materializer);
               const at = `${kind} ${i}: `;
               expect(at + (await theLoad(materializer))).toBe(at + before);
               if (before !== "loads") refused[kind]++;
            }
            // A fault that no check refuses, nearly always, proves nothing.
            for (const kind of PLANTS) {
               expect(refused[kind]).toBeGreaterThan(PER_MODEL / 12);
            }
         },
         { timeout: 60_000 },
      );
   });

   it("is found in a note that is its text alone", () => {
      const source = { type: "table", f: { notes: ["#(partition) a"] } };
      const modelDef = { contents: { s: source } } as unknown as ModelDef;
      expect(collectRetiredRouteMarkers(modelDef, [])).toHaveLength(1);
      expect(walkForLoadChecks(modelDef).retiredRoute).toBe(true);
   });
});

describe("a source nested past the depth the retired-route check reads", () => {
   const chain = (length: number, end: unknown = 1): unknown => {
      let node = end;
      for (let i = 0; i < length; i++) node = { next: node };
      return node;
   };
   const modelWith = async (planted: unknown) => {
      const compiled = await load(
         shaped("extended"),
         "entry.malloy",
      ).getModel();
      const modelDef = structuredClone(compiled._modelDef);
      (modelDef.contents.shape as unknown as Obj).planted = planted;
      return runtimeOver({})._loadModelFromModelDef(modelDef);
   };

   it("is refused as before, at each depth around it", async () => {
      const outcomes = new Set<string>();
      for (let past = -4; past <= 4; past++) {
         const materializer = await modelWith(
            chain(MAX_RETIRED_ROUTE_WALK_DEPTH + past),
         );
         const before = await everyCheck(materializer);
         expect(await theLoad(materializer)).toBe(before);
         outcomes.add(before);
      }
      expect(outcomes.size).toBe(2);
   });

   it("is refused as before when a shorter path also leads to it", async () => {
      const shared = chain(120);
      for (const planted of [
         [chain(120, shared), shared],
         [shared, chain(120, shared)],
      ]) {
         const materializer = await modelWith(planted);
         expect(await theLoad(materializer)).toBe(
            await everyCheck(materializer),
         );
      }
   });

   it("still has its other faults found", async () => {
      const note = { notes: [{ text: TAG_PAST_BOUND, at: AT }] };
      for (const planted of [
         chain(20_000, { annotations: note }),
         chain(900, { type: "sql_select", name: "z", selectSegments: [7] }),
      ]) {
         const materializer = await modelWith(planted);
         expect(await theLoad(materializer)).toBe(
            await everyCheck(materializer),
         );
      }
   });

   /** What the check, and the walk, say of sources `a` and then `b`. */
   const verdicts = (a: unknown, b: unknown) => {
      const source = (planted: unknown) => ({ type: "table", planted });
      const contents = { a: source(a), b: source(b) };
      const modelDef = { contents } as unknown as ModelDef;
      return {
         refused: collectRetiredRouteMarkers(modelDef, []).length > 0,
         asked: walkForLoadChecks(modelDef).retiredRoute,
      };
   };

   it("is found when another source led to its depths first", () => {
      const shared = chain(120);
      expect(verdicts(shared, chain(120, shared))).toEqual({
         refused: true,
         asked: true,
      });
      const ring: Obj[] = Array.from({ length: 150 }, () => ({}));
      ring.forEach((node, i) => (node.next = ring[(i + 1) % ring.length]));
      expect(verdicts(ring[0], chain(100, ring[75]))).toEqual({
         refused: true,
         asked: true,
      });
   });

   it("is never missed, whatever is shared or holds itself", () => {
      const random = sequence(11);
      let refused = 0;
      let asked = 0;
      for (let graph = 0; graph < 300; graph++) {
         const length = 100 + random(320);
         const nodes: Obj[] = Array.from({ length }, () => ({}));
         const skip = 1 + random(3);
         nodes.forEach((node, i) => {
            // In either order, so the long way to a node may come second.
            const links = [
               ["near", nodes[i + 1]],
               ["far", nodes[i + 1 + random(skip * 2)]],
            ].filter(([, to]) => to !== undefined);
            if (random(2)) links.reverse();
            if (random(400) < skip) links.shift();
            Object.assign(node, Object.fromEntries(links));
            if (graph % 10 === 0 && i === 90) node.back = nodes[random(90)];
         });
         const said = verdicts(nodes[random(length)], nodes[0]);
         if (said.refused) refused++;
         if (said.asked) asked++;
         expect(said.asked || !said.refused).toBe(true);
      }
      expect(refused).toBeGreaterThan(30);
      expect(asked).toBeLessThan(300);
   });
});
