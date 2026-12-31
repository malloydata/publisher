// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `examples/clinical-records` is the worked example for governing a model
 * against an access policy. This pins its two halves:
 *
 *   - The clean package loads with no warning at all, every field on every
 *     published surface is classified, every gate reads only `#(secure)`
 *     givens, and each surface's gates decide the way the policy's workforce
 *     table says.
 *   - Each seeded violation under `violations/` has the outcome its README
 *     promises: the one a `#(carries)` ceiling catches refuses the load with
 *     its reason, a join bypass loads with a `join-bypass` warning, and the
 *     ones that only a review can catch load, and leak.
 *
 * Runs through `Package.create`, because the refusals and the query boundary
 * are package-level.
 */
import { unrecordedAudit } from "../governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { GivenValue } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   AccessDeniedError,
   BadRequestError,
   NotQueryableError,
} from "../../errors";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import { QueryPrivileges } from "./model_query_request";

const EXAMPLE = path.resolve(
   import.meta.dir,
   "../../../../../examples/clinical-records",
);
const ORG = "e002090d-4e92-300e-b41e-7d1f21dee4c6";

async function load(dir: string): Promise<{
   pkg: Package;
   close: () => Promise<void>;
}> {
   const { MalloyConfig, FixedConnectionMap } = await import(
      "@malloydata/malloy"
   );
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   const malloyConfig = new MalloyConfig({ connections: {} });
   malloyConfig.wrapConnections(
      () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
   );
   try {
      const pkg = await packageFromFolder({
         environmentName: "examples",
         packageName: "clinical-records",
         packagePath: dir,
         connections: malloyConfig,
      });
      return { pkg, close: () => duckdb.close() };
   } catch (error) {
      await duckdb.close();
      throw error;
   }
}

/** A copy of the package with one seeded violation in place of the file its variant names. */
function withViolation(name: string): { dir: string; cleanup: () => void } {
   const variant = fs
      .readdirSync(path.join(EXAMPLE, "violations", name))
      .find((f) => f.endsWith(".malloy.txt"))!;
   const target = variant.replace(/\.txt$/, "");
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "clinical-violation-"));
   for (const file of [
      "base.malloy",
      "core.malloy",
      "deidentify.malloy",
      "domains.malloy",
      "index.malloy",
      "publisher.json",
   ].filter((f) => f !== target)) {
      fs.copyFileSync(path.join(EXAMPLE, file), path.join(dir, file));
   }
   // Copied, not linked: the package sandbox refuses a link out of the
   // package (duckdb_lockdown.ts).
   fs.cpSync(path.join(EXAMPLE, "data"), path.join(dir, "data"), {
      recursive: true,
   });
   fs.copyFileSync(
      path.join(EXAMPLE, "violations", name, variant),
      path.join(dir, target),
   );
   return {
      dir,
      cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
   };
}

describe("examples/clinical-records, clean", () => {
   let pkg: Package;
   let close: () => Promise<void>;
   beforeAll(async () => {
      ({ pkg, close } = await load(EXAMPLE));
   });
   afterAll(async () => close());

   const run = (query: string, givens: Record<string, unknown>) =>
      pkg.getModel("index.malloy")!.runQuery(
         unrecordedAudit(),
         {
            query,
            filterParams: {},
            givens: givens as Record<string, GivenValue>,
         },
         QueryPrivileges.of({ bypassFilters: true }),
      );

   it("loads with no warning", () => {
      expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);
   });

   it("classifies every published field and gates every domain on secure givens only", () => {
      const summary = pkg.getClassificationSummary();
      expect(summary).toBeDefined();
      const domains = summary!.sources;
      expect(domains.map((d) => d.name).sort()).toEqual([
         "billing",
         "partner_lds",
         "patient_chart",
         "population_health",
         "research",
      ]);
      for (const d of domains) {
         expect(d.unclassified).toBe(0);
         expect(d.carries).toBeDefined();
         // What a domain serves stays within what it declares.
         for (const c of Object.keys(d.classCounts)) {
            expect(d.carries).toContain(c);
         }
      }
      for (const name of ["research", "population_health", "partner_lds"]) {
         const d = domains.find((x) => x.name === name)!;
         expect(d.classCounts["phi.direct_identifier"]).toBeUndefined();
      }
      // Every gate on a published domain reads only #(secure) givens.
      const sources = pkg.getModel("index.malloy")!.getSources() ?? [];
      for (const name of domains.map((d) => d.name)) {
         const src = sources.find((x) => x.name === name)!;
         const secure = new Set(
            (src.givens ?? []).filter((g) => g.secure).map((g) => g.name),
         );
         const gates = [...(src.authorize ?? []), ...(src.accessFilter ?? [])];
         expect(gates.length).toBeGreaterThan(0);
         for (const gate of gates) {
            const read = [...gate.matchAll(/\$([A-Z_]+)/g)].map((m) => m[1]);
            expect(read.length).toBeGreaterThan(0);
            for (const g of read) expect(secure.has(g)).toBe(true);
         }
      }
   });

   it("scopes a clinician to their organizations and refuses the wrong workforce class", async () => {
      const own = await run(
         "run: patient_chart -> { aggregate: n is count(organization.organization_name) }",
         {
            ROLES: ["clinical"],
            ORGANIZATIONS: [ORG],
         },
      );
      expect(own.compactResult).toEqual([{ n: 1 }]);
      await expect(
         run("run: patient_chart -> { aggregate: encounter_count }", {
            ROLES: ["billing"],
            ORGANIZATIONS: [ORG],
         }),
      ).rejects.toBeInstanceOf(AccessDeniedError);
      await expect(
         run("run: partner_lds -> { aggregate: encounter_count }", {
            ROLES: ["partner"],
            ATTRIBUTES: [],
         }),
      ).rejects.toBeInstanceOf(AccessDeniedError);
   });

   it("refuses the bases and cores as query targets", async () => {
      await expect(
         run("run: patients_core -> { aggregate: patient_count }", {
            ROLES: ["clinical"],
         }),
      ).rejects.toBeInstanceOf(NotQueryableError);
   });

   it("lists only the sources the caller's discovery shows when refusing an unpublished name", async () => {
      const refusal = async (query: string) => {
         try {
            await run(query, { ROLES: ["billing"] });
         } catch (error) {
            return error as Error;
         }
         throw new Error(`expected ${query} to be refused`);
      };
      // The model read with these givens lists only billing.
      const missing = await refusal("run: nope -> { aggregate: n is count() }");
      expect(missing).toBeInstanceOf(NotQueryableError);
      expect(missing.message).toBe(
         "No published source named 'nope' in index.malloy. " +
            "Published sources: billing. Fix: query one of those.",
      );
      // A hidden source reads the same, but for the caller's own word.
      const hidden = await refusal(
         "run: patients_core -> { aggregate: n is count() }",
      );
      expect(hidden.message).toBe(
         missing.message.replace("'nope'", "'patients_core'"),
      );
   });

   it("caps ages at 90 on the research surface", async () => {
      const r = await run(
         "run: research -> { aggregate: oldest is max(patient.age) }",
         { ROLES: ["researcher"] },
      );
      expect(r.compactResult).toEqual([{ oldest: 90 }]);
   });

   it("withholds the year of birth past age 89 on the research surface", async () => {
      const r = await run(
         "run: research -> { aggregate: earliest is min(patient.birth_year) }",
         { ROLES: ["researcher"] },
      );
      expect(Number(r.compactResult[0].earliest)).toBeGreaterThanOrEqual(1930);
   });
});

describe("examples/clinical-records, the data app's queries", () => {
   let pkg: Package;
   let close: () => Promise<void>;
   // The app's own constants, so a query it gains is covered without editing this spec.
   let app: {
      SURFACES: Array<{ name: string }>;
      PERSONAS: Array<{
         id: string;
         givens: Record<string, unknown>;
         expect: Record<string, string>;
      }>;
      SAMPLES: Record<string, unknown>;
      DEID: Record<
         string,
         { persona: string; ages: string; precision: string }
      >;
      ATTEMPTS: Array<{
         id: string;
         query: (on: string) => string;
         local?: boolean;
      }>;
      probeQuery: (surface: string) => string;
      sampleQuery: (surface: string) => string;
   };
   beforeAll(async () => {
      ({ pkg, close } = await load(EXAMPLE));
      app = await import(path.join(EXAMPLE, "public/app/tiles.js"));
   });
   afterAll(async () => close());

   const run = (query: string, givens: Record<string, unknown>) =>
      pkg.getModel("index.malloy")!.runQuery(
         unrecordedAudit(),
         {
            query,
            filterParams: {},
            givens: givens as Record<string, GivenValue>,
         },
         QueryPrivileges.of({ bypassFilters: true }),
      );

   it("serves each persona's count and sample on the domain the policy admits it to, and refuses the rest", async () => {
      for (const persona of app.PERSONAS) {
         for (const { name } of app.SURFACES) {
            const probe = run(app.probeQuery(name), persona.givens);
            if (persona.expect[name] === undefined) {
               await expect(probe).rejects.toBeInstanceOf(AccessDeniedError);
               continue;
            }
            await probe;
            if (app.SAMPLES[name]) {
               await run(app.sampleQuery(name), persona.givens);
            }
         }
      }
   });

   it("serves the de-identification comparison as the personas that run it", async () => {
      for (const { persona, ages, precision } of Object.values(app.DEID)) {
         const givens = app.PERSONAS.find((p) => p.id === persona)!.givens;
         await run(ages, givens);
         await run(precision, givens);
      }
   });

   it("serves a count and a patient-count query on the research and population surfaces", async () => {
      for (const [surface, role] of [
         ["research", "researcher"],
         ["population_health", "quality"],
         ["partner_lds", "partner"],
      ]) {
         await run(`run: ${surface} -> { aggregate: n is count() }`, {
            ROLES: [role],
            ATTRIBUTES: ["dua-signed"],
         });
      }
      await run(
         "run: research -> { group_by: conditions.condition; aggregate: conditions.diagnosis_count }",
         {
            ROLES: ["researcher"],
         },
      );
      await run(
         "run: population_health extend { dimension: d is started_at.month } -> { group_by: d }",
         {
            ROLES: ["quality"],
         },
      );
   });

   it("refuses each attempt the app shows, and a researcher's own extend, relabel and self-join", async () => {
      const researcher = { ROLES: ["researcher"] };
      for (const attempt of app.ATTEMPTS.filter((a) => !a.local)) {
         await expect(
            run(attempt.query("research"), researcher),
         ).rejects.toBeDefined();
      }
      for (const query of [
         "run: research extend { dimension: x is patient.SSN } -> { group_by: x }",
         "run: research extend { dimension: k is PATIENT } -> { group_by: k }",
         'run: research extend { join_many: r2 is research on Id = r2.Id and patient.SSN = "x" } -> { aggregate: n is r2.encounter_count }',
         "source: mine is research extend { dimension: y is patient.SSN }\nrun: mine -> { group_by: y }",
         "run: research extend {\n#(classification) \"none\"\n dimension: y is concat(patient.SSN, '') } -> { group_by: y }",
         'run: research extend {\n#(carries) ["phi.direct_identifier"]\n dimension: y is patient.SSN } -> { group_by: y }',
      ]) {
         await expect(run(query, researcher)).rejects.toBeInstanceOf(
            BadRequestError,
         );
      }
   });
});

describe("examples/clinical-records, seeded violations", () => {
   it("refuses 01-research-reidentifies with its reason", async () => {
      const { dir, cleanup } = withViolation("01-research-reidentifies");
      try {
         let caught: unknown;
         try {
            const { close } = await load(dir);
            await close();
         } catch (error) {
            caught = error;
         }
         expect(caught).toBeInstanceOf(BadRequestError);
         expect((caught as Error).message).toContain(
            "source research (index.malloy) carries [none, phi.clinical, phi.financial, phi.quasi_identifier] but exposes person.ssn",
         );
      } finally {
         cleanup();
      }
   });

   it("loads 05-billing-reopened with a join-bypass warning naming billing joining patient", async () => {
      const { dir, cleanup } = withViolation("05-billing-reopened");
      try {
         const { pkg, close } = await load(dir);
         try {
            const bypass = (pkg.getPackageMetadata().warnings ?? []).filter(
               (w) => w.code === "join-bypass",
            );
            expect(bypass.length).toBeGreaterThan(0);
            expect(bypass.map((w) => w.message)).toContainEqual(
               expect.stringContaining(
                  "source billing (index.malloy) is open to every caller and joins patient (source patients_core), which is locked",
               ),
            );
         } finally {
            await close();
         }
      } finally {
         cleanup();
      }
   });

   it("loads 06-birth-year-over-89, and a researcher reads a birth year below 1930", async () => {
      const { dir, cleanup } = withViolation("06-birth-year-over-89");
      try {
         const { pkg, close } = await load(dir);
         try {
            expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);
            const r = await pkg.getModel("index.malloy")!.runQuery(
               unrecordedAudit(),
               {
                  query: "run: research -> { aggregate: earliest is min(patient.birth_year) }",
                  filterParams: {},
                  givens: { ROLES: ["researcher"] } as Record<
                     string,
                     GivenValue
                  >,
               },
               QueryPrivileges.of({ bypassFilters: true }),
            );
            expect(Number(r.compactResult[0].earliest)).toBeLessThan(1930);
         } finally {
            await close();
         }
      } finally {
         cleanup();
      }
   });

   it.each([
      ["02-mislabeled-identifier"],
      ["03-billing-all-organizations"],
      ["04-requester-asserted-scope"],
   ])("loads %s, which only a review can catch", async (name) => {
      const { dir, cleanup } = withViolation(name);
      try {
         const { pkg, close } = await load(dir);
         try {
            expect(pkg.getPackageMetadata().warnings ?? []).toEqual([]);
         } finally {
            await close();
         }
      } finally {
         cleanup();
      }
   });
});
