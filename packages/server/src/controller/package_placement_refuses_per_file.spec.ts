// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A non-strict placement of a version its host already accepted refuses a
 * model file that does not compile, rather than failing the version
 * (docs/inputs.md, §5): through the package routes' controller, over a real
 * Environment, registry and compiled versions, on a worker with no row for
 * the version yet. The request is accepted when it sends `strict=false`, or
 * carries a `contractLocation`, `manifestLocation` or `bindingRecord` and no
 * `strict`; a user's first publish, with neither, is strict and fails.
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import request from "supertest";
import { internalErrorToHttpError, ModelRefusedError } from "../errors";
import { unrecordedAudit } from "../service/governance/access_record";
import { Environment } from "../service/environment/environment";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import type { LoadFinding } from "../service/inputs/binding_check";
import type { Package } from "../service/package/package";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";
import { fakeOf } from "../test_helpers/store_fakes";
import { usePackageLoadPool } from "../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { testRetrieval } from "../test_helpers/test_retrieval";
import { loadFindingsAnswer, PackageController } from "./package.controller";
import { heldModel } from "../test_helpers/spec_environment";

const ENV_NAME = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";
const GOOD = `source: ok is duckdb.sql("select 1 as a")\n`;
const BROKEN = `source: bad is duckdb.sql("select 1 as a") extend {
   dimension: x is no_such_field
}
`;

let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let controller: PackageController;

/** A plain version (no materialization) at a location of its own. */
function source(files: Record<string, string>): string {
   const dir = path.join(root, "sources", "1.0.0");
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: PKG, version: "1.0.0" }),
   );
   for (const [name, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, name), text);
   }
   return dir;
}

function place(
   files: Record<string, string>,
   strict: boolean | undefined,
   extra: Record<string, unknown> = {},
): Promise<Package> {
   return controller.addPackage(
      ENV_NAME,
      { name: PKG, location: source(files), ...extra },
      strict,
   );
}

/** The HTTP answer a refused publish gets. */
async function refusal(promise: Promise<unknown>) {
   const error = await promise.then(
      () => undefined,
      (err: unknown) => err,
   );
   expect(error).toBeDefined();
   return internalErrorToHttpError(error as Error, { log: false });
}

function codes(pkg: Package): string[] {
   return (loadFindingsAnswer(pkg).inputFindings ?? []).map((f) => f.code);
}

describe("a placement of a version with a model file that does not compile", () => {
   usePackageLoadPool();

   beforeEach(async () => {
      ({ root, envPath, db, repo } = await openTempStorage(
         "placement-refuses-",
         {
            id: ENV_ID,
            name: ENV_NAME,
         },
      ));
      env = await Environment.create(ENV_NAME, envPath, []);
      env.bindVersions(repo, ENV_ID, {
         downloaderFor: (_packageName, location) => (stagingPath) =>
            fs.promises.cp(location, stagingPath, { recursive: true }),
      });
      const admin = fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: async () => env,
         downloadPackageInto: async (
            _environmentName: string,
            _packageName: string,
            location: string,
            targetPath: string,
         ) => {
            await fs.promises.cp(location, targetPath, { recursive: true });
         },
      });
      controller = new PackageController(admin, testRetrieval(admin));
   });

   afterEach(async () => {
      await env.closeAllConnections();
      await disposeTempStorage({ db, root });
   });

   it("re-placed with strict=false, refuses that file with load-model-refused and serves the rest", async () => {
      const pkg = await place(
         { "good.malloy": GOOD, "broken.malloy": BROKEN },
         false,
      );
      expect(pkg.getVersionId()).toBe("1.0.0");

      const findings = loadFindingsAnswer(pkg).inputFindings ?? [];
      expect(findings.map((f) => f.code)).toEqual(["load-model-refused"]);
      expect(findings[0].severity).toBe("error");

      const ok = await (await heldModel(pkg, "good.malloy"))!.runQuery(
         unrecordedAudit(),
         {
            query: "run: ok -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         },
      );
      expect(ok.compactResult).toEqual([{ a: 1 }]);
      const error = await (await heldModel(pkg, "broken.malloy"))!
         .runQuery(unrecordedAudit(), {
            query: "run: bad -> { select: a }",
            filterParams: {},
            responseShape: "compact",
         })
         .catch((e: unknown) => e);
      expect(error).toBeInstanceOf(ModelRefusedError);
   });

   it("placed with a bindingRecord and no strict, is accepted the same way", async () => {
      const pkg = await place(
         { "good.malloy": GOOD, "broken.malloy": BROKEN },
         undefined,
         { bindingRecord: { generation: 1, handles: [] } },
      );
      expect(codes(pkg)).toContain("load-model-refused");
      expect(codes(pkg)).not.toContain("load-nothing-servable");
   });

   it("with every model file broken, answers 200 with load-nothing-servable", async () => {
      const pkg = await place(
         {
            "one.malloy": BROKEN,
            "two.malloy": BROKEN.replace("bad", "worse"),
         },
         false,
      );
      expect(codes(pkg).sort()).toEqual([
         "load-model-refused",
         "load-model-refused",
         "load-nothing-servable",
      ]);
   });

   it("dry-run with strict=false, answers as the placement would", async () => {
      const answer = await controller.dryRunPackage(
         ENV_NAME,
         {
            name: PKG,
            location: source({ "good.malloy": GOOD, "broken.malloy": BROKEN }),
         },
         false,
      );
      expect((answer.inputFindings ?? []).map((f) => f.code)).toEqual([
         "load-model-refused",
      ]);
   });

   it("fails a user's first publish, strict by default, whole", async () => {
      const answered = await refusal(
         place({ "good.malloy": GOOD, "broken.malloy": BROKEN }, undefined),
      );
      expect(answered.status).toBe(424);
      expect(JSON.stringify(answered.json)).toMatch(/no_such_field/);
      expect(await env.getVersionService()!.isVersioned(PKG)).toBe(false);
   });

   it("fails a placement that sends strict=true, whole", async () => {
      const answered = await refusal(
         place({ "good.malloy": GOOD, "broken.malloy": BROKEN }, true, {
            bindingRecord: { generation: 1, handles: [] },
         }),
      );
      expect(answered.status).toBe(424);
   });
});

describe("a publish's answer", () => {
   const finding = {
      id: "f1",
      code: "load-model-refused",
      severity: "error",
      scope: "source",
      cause: "package",
      message: "A model file of this version does not compile.",
      fix: "Fix the file and publish a new version.",
      detectedAt: "2026-12-17T00:00:00.000Z",
      phase: "load",
   } as unknown as LoadFinding;

   type Warnings = NonNullable<
      Awaited<ReturnType<Environment["describePackage"]>>["warnings"]
   >;
   const warning = (code: string): Warnings[number] => ({
      code,
      severity: "warn",
      message: code,
   });

   function app(
      findings: LoadFinding[],
      own: Warnings = [],
      typeChanges: Warnings = [],
   ) {
      const added = fakeOf<Package>({
         getInputFindings: () => findings,
         inputsAnswer: () => ({}),
         missingInputs: () => ({}),
         getPackageMetadata: () => ({ name: PKG, warnings: own }),
      });
      return buildRouteApp({
         packageController: { addPackage: async () => added },
         environmentStore: {
            getEnvironment: async () =>
               fakeOf<Environment>({
                  describePackage: async () => ({
                     name: PKG,
                     versionId: "1.0.0",
                     warnings: own,
                  }),
                  contentHashOf: () => undefined,
                  inputTypeChanges: async () => typeChanges,
               }),
         },
      });
   }

   // The legacy alias answers as the route it mirrors.
   for (const route of ["environments", "projects"]) {
      it(`carries the load's findings as inputFindings, on /${route}`, async () => {
         const res = await request(app([finding]))
            .post(`${API_PREFIX}/${route}/acme/packages?strict=false`)
            .send({ name: PKG, location: "/tmp/sales" })
            .expect(200);
         expect(res.body.name).toBe(PKG);
         expect(
            (res.body.inputFindings as LoadFinding[]).map((f) => f.code),
         ).toEqual(["load-model-refused"]);
      });

      it(`has what the types say beside the package's own warnings, on /${route}`, async () => {
         const res = await request(
            app([], [warning("own")], [warning("load-input-type-changed")]),
         )
            .post(`${API_PREFIX}/${route}/acme/packages`)
            .send({ name: PKG, location: "/tmp/sales" })
            .expect(200);
         expect((res.body.warnings as Warnings).map((w) => w.code)).toEqual([
            "own",
            "load-input-type-changed",
         ]);
      });

      it(`carries none when the load reported none, on /${route}`, async () => {
         const res = await request(app([]))
            .post(`${API_PREFIX}/${route}/acme/packages`)
            .send({ name: PKG, location: "/tmp/sales" })
            .expect(200);
         expect(res.body.inputFindings).toBeUndefined();
      });
   }
});
