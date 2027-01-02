// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version that keeps no model in memory, with an extract and a stored
 * table: its builds, its answers, and what it does after a change of the origin. The
 * extract's catalog is a DuckLake in a real Postgres, as in extract_runner.ts.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { unloadVersion } from "../../../src/test_helpers/unload_version";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { BaseConnection } from "@malloydata/malloy/connection";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { VersionMaker } from "../../../src/service/compile/saves/version_maker";
import { VersionRef } from "../../../src/service/core/identity";
import { runStoreBindingResolverFor } from "../../../src/service/materialization";
import { PackageLoadPool } from "../../../src/service/package/load/package_load_pool";
import type { ManifestEntry } from "../../../src/service/materialization/domain/types";
import { nextRefreshTimestamp } from "../../../src/service/inputs/schema_reader";
import { withModel } from "../../../src/service/package/load_package";
import { DescribeTimeoutError } from "../../../src/service/extracts/describe_timeout";
import {
   ExtractPlanWaits,
   NotAskedYetError,
} from "../../../src/service/extracts/extract_plan_waits";
import * as extractName from "../../../src/service/address/extract_name";
import { ExtractBinder } from "../../../src/service/extracts/extract_binding";
import { Package } from "../../../src/service/package/package";
import type { StartingEnvironment } from "../../../src/service/environment/environment";
import { bindAtStart } from "../../../src/service/start/bind_at_start";
import { HeldVersions } from "../../../src/service/start/held_versions";
import { startVersions } from "../../../src/service/start/start_versions";
import type {
   VersionBindingStore,
   VersionContractStore,
} from "../../../src/storage/DatabaseInterface";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { answerTo, plain } from "../../../src/test_helpers/every_query";
import { checksOver, modelsIn } from "../../../src/test_helpers/held_checks";
import { runToSettled } from "../../../src/test_helpers/materialization_service_harness";
import type { InputContract } from "../../../src/service/inputs/contract";
import { setInputCheckModeForTests } from "../../../src/service/inputs/binding_check";
import { pollUntil } from "../../../src/test_helpers/poll";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const KEY = ["held", "1.0.0"] as const;
const MODEL = `#(extract) into="credible.held_copy"
query: copied is pg.table('public.orders') -> { select: id, name, amount }
source: reader is copied extend { measure: revenue is amount.sum() }

#(materialize)
source: kept is pg.table('public.orders') -> { group_by: name; aggregate: n is count() }
source: other is pg.table('public.others')
source: alike is pg.table('"extract target".held_copy')
source: direct is credible.table('held_copy')
`;
/** What no load may serve: each would run the extract's query live. */
const REFINED = {
   "a where: on a column its copy lacks": `${MODEL}
query: refined is copied + { where: region = 'north' }
`,
   "a where: on an output that names something else": `${MODEL}
#(extract) into="credible.swapped"
query: swapped is pg.table('public.orders') -> { group_by: id, name is region }
query: refined is swapped + { where: name = 'a' }
`,
   "a view that nests it": `${MODEL}
source: viewed is pg.table('public.orders') extend {
   #(extract) into="credible.by_name"
   view: by_name is { group_by: name }
   view: nested is { group_by: id; nest: by_name }
}
`,
} as const;
const FROM_COPY = { servedFrom: "extract" };
const BY_READER = "run: reader -> { aggregate: revenue }";

describe.skipIf(!URL)("a held version with an extract", () => {
   let x: ExtractEnvironment;
   let pool: PackageLoadPool;
   let held: HeldVersions;
   let checks: ReturnType<
      ConstructorParameters<typeof HeldVersions>[0]["checks"]
   >;
   let directory: string;
   let told: Partial<StartingEnvironment> = {};
   /** What a bind waits for before it begins. */
   let bindsAfter: Promise<void> = Promise.resolve();

   beforeAll(async () => {
      directory = fs.mkdtempSync(path.join(os.tmpdir(), "held-extracts-"));
      x = await openExtractEnvironment({
         postgresUrl: URL!,
         postgresOrigin: true,
      });
      await x.origin(
         "CREATE TABLE public.orders (id bigint primary key, name text, amount numeric(12,2), region text)",
         "INSERT INTO public.orders VALUES (1, 'a', 10.00), (2, 'b', 20.00)",
         "CREATE TABLE public.others (id bigint)",
         "CREATE TABLE public.own (id bigint, amount numeric(12,2))",
         "INSERT INTO public.own VALUES (1, 10.00), (2, 20.00)",
         "CREATE TABLE public.noted (id integer, amount numeric(12,2), note text)",
         "INSERT INTO public.noted VALUES (9, 10.00, 'x'), (10, 20.00, 'y')",
         'CREATE SCHEMA "extract target"',
         'CREATE TABLE "extract target".held_copy (id bigint)',
      );
      const { environment, repository } = x;
      environment.setRunStoreBindingResolver(
         runStoreBindingResolverFor(repository, "env-1"),
      );
      environment.bindVersions(repository, "env-1", {
         downloaderFor: (_name, location) => async (staging) => {
            await fs.promises.cp(location, staging, { recursive: true });
         },
         contracts: repository as VersionContractStore,
         bindings: repository as VersionBindingStore,
      });
      pool = new PackageLoadPool(1);
      ({ held: checks } = await checksOver(environment)());
      held = new HeldVersions({
         models: modelsIn(directory),
         directory,
         maker: new VersionMaker(pool),
         pool,
         bind: async (...given) => {
            await bindsAfter;
            return bindAtStart(...given);
         },
         checks: () => checks,
         inStore: async () => undefined,
         environment: () => ({ ...environment.atStart(), ...told }),
      });
      environment.setVersionHolder(held);
      await publish(MODEL, KEY[1]);
   }, 300_000);

   afterAll(async () => {
      held?.stop();
      await x?.close();
      await pool?.shutdown();
      fs.rmSync(directory, { recursive: true, force: true });
   });

   /** A folder with `model` as the files of `version`. */
   const folderWith = (
      model: string,
      version: string,
      name = KEY[0] as string,
   ): string => {
      const folder = fs.mkdtempSync(path.join(directory, "files-"));
      writePackageFiles(
         folder,
         { "m.malloy": model },
         { manifest: { name, version } },
      );
      return folder;
   };
   const dropSaves = () => {
      for (const each of fs.readdirSync(directory)) {
         if (!each.startsWith("files-")) {
            fs.rmSync(path.join(directory, each), { recursive: true });
         }
      }
   };
   const publish = (
      model: string,
      version: string,
      name = KEY[0] as string,
   ) => {
      const source = folderWith(model, version, name);
      return x.environment.getVersionService()!.publish(
         name,
         async (staging) => {
            await fs.promises.cp(source, staging, { recursive: true });
         },
         {
            sourceLocation: source,
            promotion: "on-publish",
         },
      );
   };
   const now = async (
      name = KEY[0] as string,
      version: string = KEY[1],
   ): Promise<Package> =>
      (await x.environment.getVersionService()!.getLoaded(name, version))!
         .loaded;
   const ask = async (query: string, name?: string, version?: string) =>
      withModel(await now(name, version), "m.malloy", (model) =>
         answerTo(model!, query),
      );
   /** The manifest entry that `name` reads the copy of the extract into `target` by. */
   const entryOf = async (target: string, name: string) => {
      const { mz } = (await now(name)) as unknown as {
         mz: { boundTables(): { boundExtractEntries(): ManifestEntry[] } };
      };
      return mz
         .boundTables()
         .boundExtractEntries()
         .find((each) => each.extract?.target === target)!;
   };
   /** Of each table that a run of everything made or failed: `built`, its code or `failed`. */
   const build = (name = KEY[0] as string, ...sourceNames: string[]) =>
      buildOf(KEY[1], name, ...sourceNames);
   const buildOf = async (
      version: string,
      name: string,
      ...sourceNames: string[]
   ) => {
      const { manifest } = await runToSettled(
         x.service,
         x.repository,
         "e1",
         name,
         120_000,
         {
            versionId: VersionRef.parse(version),
            forceRefresh: true,
            ...(sourceNames.length > 0 && { sourceNames }),
         },
      );
      return Object.fromEntries([
         ...Object.values(manifest?.entries ?? {}).map((entry) => [
            entry.sourceName,
            "built",
         ]),
         ...Object.values(manifest?.failures ?? {}).map((failure) => [
            failure.sourceName,
            failure.code ?? "failed",
         ]),
      ]);
   };

   /** The version of `name`, as a start of the server finds it. */
   const startAgain = async (name: string, version: string = KEY[1]) => {
      held.release({
         environmentName: "e1",
         packageName: name,
         versionId: version,
      });
      unloadVersion(x.environment, name, version);
      const own = x.environment.atStart();
      const { started } = await startVersions({
         hold: checks.hold,
         environments: [
            {
               ...own,
               ...told,
               versions: async () =>
                  (await own.versions()).filter(
                     ({ packageName, versionId }) =>
                        packageName === name && versionId === version,
                  ),
            },
         ],
         inStore: undefined,
         directory,
         maker: new VersionMaker(pool),
         workers: 1,
         bind: bindAtStart,
         progress: () => {},
      });
      expect(started).toMatchObject([{ state: "loaded" }]);
      held.hold(started[0]);
      return started[0];
   };

   it("answers from the copy that its run made, and keeps it once the origin changed", async () => {
      // Never live: it has no copy yet.
      expect(await ask(BY_READER)).not.toHaveProperty("rows");
      expect((await now()).getExtractPlan()).toHaveLength(1);

      expect(await build()).toEqual({ kept: "built", copied: "built" });
      const copied = await ask(BY_READER);
      expect(copied).toMatchObject({
         rows: [expect.stringContaining("30")],
         servedFrom: "extract",
      });
      // Nothing that a caller is sent has the name that only a save uses.
      const sent = JSON.stringify(
         plain(
            await withModel(await now(), "m.malloy", (model) =>
               model!.runQuery(unrecordedAudit(), { query: BY_READER }),
            ),
         ),
      );
      expect(sent).toContain(".held_copy__x");
      expect(sent).not.toContain("extract target");
      const pkg = await now();
      const [{ fields }] = await pkg.entitiesAtAddresses(pkg.getEntities()!);
      const tableOf = (source: string) =>
         fields!.find((f) => f.source === source && f.name === "id")!.table;
      expect(tableOf("direct")).toEqual({
         connection: "credible",
         catalog: "credible",
         schema: "extracts",
         name: expect.stringMatching(/^held_copy__x/),
      });
      expect(tableOf("alike")).toEqual({
         connection: "pg",
         schema: '"extract target"',
         name: "held_copy",
      });
      expect(
         await ask("run: kept -> { select: *; order_by: name }"),
      ).toMatchObject({ servedFrom: "database" });

      await x.origin(
         "ALTER TABLE public.orders ALTER amount TYPE text USING amount::text",
         'ALTER TABLE "extract target".held_copy ALTER id TYPE text',
      );
      expect(await build()).toEqual({
         // It is grouped by another column than the one that changed.
         kept: "built",
         copied: "source_refused",
      });
      expect(await ask(BY_READER)).toEqual(copied);
      // A table that a database names as a save names a target is an input.
      expect(await ask("run: alike -> { select: id }")).toMatchObject({
         refused: { name: "SourceRefusedError" },
      });
      // The table that did not change still answers.
      expect(await ask("run: other -> { aggregate: n is count() }")).toEqual(
         expect.objectContaining({ servedFrom: null }),
      );
   }, 300_000);

   it.each([
      [
         "view",
         `#(extract) into="credible.over_view"
source: copied is pg.table('public.over_view') -> { group_by: region; aggregate: n is count() }
source: viewed is copied extend {
   #(materialize) name="public.over_view_stored"
   view: by_region is { group_by: region; aggregate: total is n.sum() }
}`,
         "run: viewed -> by_region",
      ],
      [
         "query",
         `source: orders is pg.table('public.over_query') extend {
   #(extract) into="credible.over_query"
   view: by_region is { group_by: region; aggregate: n is count() }
}
#(materialize) name="public.over_query_stored"
query: stored is orders -> by_region`,
         "run: stored",
      ],
   ])(
      "is published with a stored %s over its extract, which is refused alone and answered from the copy",
      async (kind, model, query) => {
         const name = `over_${kind}`;
         await x.origin(
            `CREATE TABLE public.${name} (id bigint, region text)`,
            `INSERT INTO public.${name} VALUES (1, 'north'), (2, 'north')`,
         );
         const refused = (pkg: Package) =>
            (pkg.getPackageMetadata().warnings ?? []).flatMap(
               ({ reason }) => reason ?? [],
            );
         const folder = folderWith(model, KEY[1], name);
         const said = await x.environment.dryRunInstall(
            name,
            (staging) => fs.promises.cp(folder, staging, { recursive: true }),
            { publish: { accepted: false }, describe: refused },
         );
         expect(said).toEqual(["extract_reader_stored"]);
         await publish(model, KEY[1], name);
         expect(refused(await now(name))).toEqual(["extract_reader_stored"]);
         expect(Object.values(await build(name))).toEqual(["built"]);
         expect(await ask(query, name)).toMatchObject({
            rows: [expect.stringContaining("2")],
            servedFrom: "extract",
         });
      },
      300_000,
   );

   it("makes no copy of an origin column that has another type, and keeps the one it has", async () => {
      const STAMPS = "stamps";
      await x.origin(
         "CREATE TABLE public.stamps (id bigint, at timestamp)",
         "INSERT INTO public.stamps VALUES (1, '2024-10-01')",
      );
      await publish(
         `#(extract) into="credible.stamps_copy"
query: copied is pg.table('public.stamps') -> { select: id, at }
#(extract) into="credible.stamps_late"
query: late is copied -> { select: at }
source: reader is late extend { measure: latest is at.max() }
source: ids is pg.table('public.stamps') extend { accept: id }`,
         KEY[1],
         STAMPS,
      );
      const LATEST = "run: reader -> { aggregate: latest }";
      expect(await build(STAMPS)).toEqual({ copied: "built", late: "built" });
      const before = await ask(LATEST, STAMPS);
      expect(before).toMatchObject({
         rows: [expect.stringContaining("2024-10-01")],
         servedFrom: "extract",
      });

      // As text, the first of the two is the greater one, and the earlier time.
      await x.origin(
         "ALTER TABLE public.stamps ALTER at TYPE text",
         "INSERT INTO public.stamps VALUES (2, '2024-11-03 01:30:00-06'), (3, '2024-11-03 01:10:00-07')",
      );
      expect(await build(STAMPS)).toMatchObject({ copied: "source_refused" });
      expect(await ask(LATEST, STAMPS)).toEqual(before);
      // A live source of the same table does not read that column.
      expect(
         await ask("run: ids -> { aggregate: n is count() }", STAMPS),
      ).toMatchObject({ servedFrom: null });
   }, 300_000);

   describe("with a stored copy whose columns differ from the contract", () => {
      const AGED = "aged";
      const RULED = "ruled";
      const LATEST = "run: reader -> { aggregate: latest }";
      const states = async () => {
         const pkg = await now(AGED);
         // Asking tells it what is bound, unless a read was under way already.
         for (let i = 0; i < 2; i++) {
            pkg.extractStatusesNow();
            await pkg.refreshExtractStatuses();
         }
         return Object.fromEntries(
            pkg
               .extractStatusesNow()!
               .map(({ target, state, finding }) => [
                  target,
                  finding ? `${state}, ${finding.code}` : state,
               ]),
         );
      };
      const BUILT = {
         copied: "built",
         flags: "built",
         ids: "built",
         kinds: "built",
         computed: "built",
         nested: "built",
      };
      const DIFFERS = "load-type-field-mismatch";
      const REFUSED = {
         refused: {
            name: "SourceRefusedError",
            message: expect.stringMatching(/Build it again/),
         },
      };

      beforeAll(async () => {
         await x.origin(
            "CREATE TABLE public.kinds (a smallint, b integer, c bigint, d numeric(12,2), e numeric(38,0), g double precision, h text, i varchar(3), k boolean, l date, m timestamp, n timestamptz)",
            "INSERT INTO public.kinds (a) VALUES (1)",
            "CREATE TABLE public.aged (id bigint, at timestamp)",
            "INSERT INTO public.aged VALUES (1, '2024-10-01')",
         );
         await publish(
            `##! experimental.givens
#(extract) into="credible.aged_copy"
query: copied is pg.table('public.aged') -> { select: id, at }
#(extract) into="credible.aged_ids"
query: ids is pg.table('public.aged') -> { group_by: id }
#(extract) into="credible.aged_flags"
query: flags is copied -> { select: id, has_at is at is not null }
#(extract) into="credible.aged_kinds"
query: kinds is pg.table('public.kinds') -> { select: * }
#(extract) into="credible.aged_computed"
query: computed is pg.table('public.kinds') -> {
   group_by: in_month is l.month, next_day is l + 1 day, in_week is m.week, known is k is not null, twice is a * 2
   aggregate: total is d.sum(), latest is n.max()
}
#(extract) into="credible.aged_nested"
query: nested is duckdb.sql("""SELECT 1 AS id, [1] AS list, {'a': 1, 'b': ['x']} AS rec, [{'c': DATE '2024-10-01'}] AS recs""") -> { select: * }
source: reader is copied extend { measure: latest is at.max() }
source: joins is ids extend { join_one: reader on id = reader.id }`,
            KEY[1],
            AGED,
         );
         await publish(
            `##! experimental.givens
#(extract) into="credible.ruled_copy"
query: copied is pg.table('public.aged') -> { select: id, at }
#(extract) into="credible.ruled_ids"
query: ids is pg.table('public.aged') -> { group_by: id }
#(extract) into="credible.ruled_flags"
query: flags is copied -> { select: id, has_at is at is not null }
source: reader is copied extend { measure: latest is at.max() }
source: joins is ids extend { join_one: reader on id = reader.id }
#(authorize) true
source: strict is copied extend { measure: s is at.max() }
source: joins_strict is ids extend { join_one: strict on id = strict.id }
#(authorize) true
source: plain_ids is ids extend { measure: p is count() }`,
            KEY[1],
            RULED,
         );
         await x.origin("ALTER TABLE public.aged ALTER at TYPE text");
         // Such a build only reports what has changed, as one of 0.30.x did.
         setInputCheckModeForTests("observe");
         expect(await build(AGED)).toEqual(BUILT);
         expect(await build(RULED)).toMatchObject({ copied: "built" });
      }, 300_000);
      afterEach(() => setInputCheckModeForTests(undefined));
      /** Its table then has the columns that the version expects. */
      const mend = async (target: string, name: string) => {
         const { physicalTableName } = await entryOf(target, name);
         const table = `credible.extracts.${physicalTableName}`;
         await x.lake(`ALTER TABLE ${table} DROP COLUMN "at"`);
         await x.lake(`ALTER TABLE ${table} ADD COLUMN "at" TIMESTAMP`);
      };

      it("only reports it where a change is only reported", async () => {
         setInputCheckModeForTests("observe");
         expect(await ask(LATEST, AGED)).toMatchObject(FROM_COPY);
         expect(await states()).toEqual({
            "credible.aged_copy": `bound, ${DIFFERS}`,
            "credible.aged_flags": "bound",
            "credible.aged_ids": "bound",
            "credible.aged_kinds": "bound",
            "credible.aged_computed": "bound",
            "credible.aged_nested": "bound",
         });
      }, 300_000);

      it("is not read by any where one of its readers is refused", async () => {
         setInputCheckModeForTests("observe");
         const answered = async (source: string) =>
            ask(`run: ${source} -> { group_by: id }`, RULED);
         for (const again of [false, true]) {
            if (again) {
               await mend("credible.ruled_copy", RULED);
               unloadVersion(x.environment, RULED, KEY[1]);
            }
            for (const source of ["ids", "plain_ids"]) {
               expect([source, await answered(source)]).toEqual([
                  source,
                  expect.objectContaining(FROM_COPY),
               ]);
            }
            for (const source of [
               "reader",
               "joins",
               "strict",
               "joins_strict",
            ]) {
               expect([source, await answered(source)]).toEqual([
                  source,
                  expect.objectContaining(REFUSED),
               ]);
            }
         }
         expect(await build(RULED, "flags")).toMatchObject({
            flags: "source_refused",
         });
      }, 300_000);

      it("refuses the build of an extract that reads it, which alone would hold the columns it is to have", async () => {
         setInputCheckModeForTests("observe");
         expect(await build(AGED, "flags")).toMatchObject({ flags: "built" });
         setInputCheckModeForTests(undefined);
         expect(await build(AGED, "flags")).toMatchObject({
            flags: "source_refused",
         });
      }, 300_000);

      it("refuses its readers, after a restart too, until it is built again", async () => {
         for (const again of [false, true]) {
            if (again) {
               await mend("credible.aged_copy", AGED);
               unloadVersion(x.environment, AGED, KEY[1]);
            }
            expect(await ask(LATEST, AGED)).toMatchObject(REFUSED);
            // Whether the query uses the join or not, as with any table.
            for (const field of ["reader.at", "id"]) {
               expect(
                  await ask(`run: joins -> { group_by: ${field} }`, AGED),
               ).toMatchObject(REFUSED);
            }
            expect(
               await ask("run: ids -> { aggregate: n is count() }", AGED),
            ).toMatchObject(FROM_COPY);
            expect(await states()).toEqual({
               "credible.aged_copy": `refused, ${DIFFERS}`,
               "credible.aged_flags": "bound",
               "credible.aged_ids": "bound",
               "credible.aged_kinds": "bound",
               "credible.aged_computed": "bound",
               "credible.aged_nested": "bound",
            });
         }
         await x.origin(
            "ALTER TABLE public.aged ALTER at TYPE timestamp USING at::timestamp",
         );
         expect(await build(AGED)).toEqual(BUILT);
         expect(await ask(LATEST, AGED)).toMatchObject({
            rows: [expect.stringContaining("2024-10-01")],
            ...FROM_COPY,
         });
      }, 300_000);
   });

   it.each<[string, (table: string) => string[]]>([
      [
         "a column that is read is dropped",
         (t) => [`ALTER TABLE ${t} DROP COLUMN amount`],
      ],
      [
         "a column that no query reads is dropped",
         (t) => [`ALTER TABLE ${t} DROP COLUMN note`],
      ],
      [
         "a number is made wider",
         (t) => [`ALTER TABLE ${t} ALTER id TYPE BIGINT`],
      ],
      [
         "a number gets decimals",
         (t) => [
            `CREATE OR REPLACE TABLE ${t} AS SELECT * REPLACE (id::DECIMAL(20,2) AS id) FROM ${t}`,
         ],
      ],
      [
         "a number becomes text in a table that replaces it",
         (t) => [
            `CREATE OR REPLACE TABLE ${t} AS SELECT * REPLACE (id::VARCHAR AS id) FROM ${t}`,
         ],
      ],
      [
         "a number becomes text in place",
         (t) => [
            `ALTER TABLE ${t} DROP COLUMN id`,
            `ALTER TABLE ${t} ADD COLUMN id VARCHAR`,
            `UPDATE ${t} SET id = '9'`,
         ],
      ],
   ])(
      "reads a copy as its build left it, before and after a restart, where %s",
      async (what, change) => {
         const NAME = `changed-${what.replaceAll(" ", "-")}`;
         const target = `credible.${NAME.replaceAll("-", "_")}`;
         await publish(
            `#(extract) into="${target}"
query: copied is pg.table('public.noted') -> { select: id, amount, note }
source: reader is copied extend { measure: revenue is amount.sum(), latest is id.max() }
#(extract) into="${target}_over"
query: over is copied -> { group_by: id, amount }`,
            KEY[1],
            NAME,
         );
         expect(await build(NAME)).toEqual({ copied: "built", over: "built" });
         const ASKED = "run: reader -> { aggregate: revenue, latest }";
         const built = await ask(ASKED, NAME);
         expect(built).toMatchObject({
            rows: [expect.stringMatching(/30.*10/)],
            ...FROM_COPY,
         });
         const { physicalTableName } = await entryOf(target, NAME);
         for (const sql of change(`credible.extracts.${physicalTableName}`)) {
            await x.lake(sql);
         }
         for (const again of [false, true]) {
            if (again) unloadVersion(x.environment, NAME, KEY[1]);
            expect(await ask(ASKED, NAME)).toEqual(built);
            // Another extract is built from it too.
            expect(await build(NAME, "over")).toMatchObject({ over: "built" });
         }
      },
      300_000,
   );

   it("awaits a build where the snapshot of its copy is gone", async () => {
      const NAME = "expired";
      await publish(
         `#(extract) into="credible.expired_copy"
query: copied is pg.table('public.own') -> { select: id, amount }
source: reader is copied extend { measure: revenue is amount.sum() }`,
         KEY[1],
         NAME,
      );
      expect(await build(NAME)).toEqual({ copied: "built" });
      expect(await ask(BY_READER, NAME)).toMatchObject(FROM_COPY);
      const { extract } = await entryOf("credible.expired_copy", NAME);
      // A catalog keeps its last snapshot.
      await x.lake("CREATE TABLE credible.extracts.later (id BIGINT)");
      await x.lake(
         `CALL ducklake_expire_snapshots('credible', versions => [${extract!.snapshot}])`,
      );
      unloadVersion(x.environment, NAME, KEY[1]);
      expect(await ask(BY_READER, NAME)).toMatchObject({
         refused: {
            message: expect.stringContaining("EXTRACT_AWAITING_BUILD"),
         },
      });
   }, 300_000);

   it("answers where a copy that cannot be read is not used, and from the last one until the next is there", async () => {
      const NAME = "unread";
      await publish(
         `#(extract) into="credible.unread_a"
query: a is pg.table('public.own') -> { select: id }
#(extract) into="credible.unread_b"
query: b is pg.table('public.own') -> { select: id, amount }
source: joined is a extend { join_one: b on id = b.id }`,
         KEY[1],
         NAME,
      );
      expect(await build(NAME)).toEqual({ a: "built", b: "built" });
      const UNUSED = "run: joined -> { group_by: id }";
      const USED = "run: joined -> { group_by: b.amount }";
      for (const query of [UNUSED, USED]) {
         expect(await ask(query, NAME)).toMatchObject(FROM_COPY);
      }

      const entry = await entryOf("credible.unread_b", NAME);
      const { physicalTableName: table, generation } = entry;
      const next = generation! + 1;
      Object.assign(entry, {
         physicalTableName: table!.replace(/__g\d+$/, `__g${next}`),
         generation: next,
      });
      expect(entry.physicalTableName).not.toBe(table);
      for (const query of [UNUSED, USED]) {
         expect(await ask(query, NAME)).toMatchObject(FROM_COPY);
      }

      Object.assign(entry, { physicalTableName: table, generation });
      await x.lake(`DROP TABLE credible.extracts.${table}`);
      unloadVersion(x.environment, NAME, KEY[1]);
      expect(await ask(UNUSED, NAME)).toMatchObject(FROM_COPY);
      expect(await ask(USED, NAME)).toMatchObject({
         refused: {
            message: expect.stringContaining("EXTRACT_AWAITING_BUILD"),
         },
      });
   }, 300_000);

   /** The contract of `name` in the store as `publisher` left it, which lacks what its extract reads. */
   const asLeftBy = async (
      publisher: string,
      name: string,
      isOrigin: (input: InputContract) => boolean,
      says: object,
   ) => {
      const contract = (await now(name)).getInputContract()!;
      expect(contract.inputs.some(isOrigin)).toBe(true);
      const key = ["env-1", name, KEY[1]] as const;
      const store = x.repository as unknown as VersionContractStore;
      const { contentHash } = (await store.getVersionContract(...key))!;
      await store.deleteVersionContract(...key);
      await store.putCapturedVersionContract(...key, {
         contentHash,
         contract: JSON.stringify({
            ...contract,
            ...says,
            needsTypes: undefined,
            capturedBy: { ...contract.capturedBy, publisher },
            inputs: contract.inputs.filter((input) => !isOrigin(input)),
         }),
      });
      unloadVersion(x.environment, name, KEY[1]);
      const upgraded = (await now(name)).getInputContract()!;
      expect(upgraded.capturedBy).toMatchObject({ publisher });
      expect(upgraded.inputs.some(isOrigin)).toBe(false);
   };

   it.each([
      ["0.30.0", { holdsExtractInputs: undefined }],
      [
         "0.30.1",
         {
            unstorable: [{ connectionName: "pg", handle: "public.own" }],
         },
      ],
   ])(
      "builds everything of a version that %s published, whose contract lacks what its extract reads",
      async (publisher, says) => {
         const NAME = `upgraded-${publisher.replaceAll(".", "-")}`;
         // Only the extract reads it, so an earlier release did not capture it.
         const model = `#(extract) into="credible.${NAME.replaceAll("-", "_")}"
query: copied is pg.table('public.own') -> { select: id, amount }
source: reader is copied extend { measure: revenue is amount.sum() }
#(materialize)
source: kept is pg.table('public.others') -> { aggregate: n is count() }`;
         await publish(model, KEY[1], NAME);
         await asLeftBy(
            publisher,
            NAME,
            ({ handle }) => handle === "public.own",
            says,
         );
         for (const isRestarted of [false, true]) {
            if (isRestarted) unloadVersion(x.environment, NAME, KEY[1]);
            expect(await build(NAME)).toEqual({
               kept: "built",
               copied: "built",
            });
            expect(await ask(BY_READER, NAME)).toMatchObject({
               rows: [expect.stringContaining("30")],
               servedFrom: "extract",
            });
         }
      },
      300_000,
   );

   it("keeps its copy through a run of everything whose plan did not come to it, behind databases that never answer", async () => {
      const LATE = "late";
      await x.origin("CREATE TABLE public.answers AS SELECT 7::bigint AS id");
      const over = (name: string) =>
         `#(extract) into="credible.${name}_copy"
query: ${name} is pg.table('public.answers') -> { select: id }
`;
      await publish(
         `${over("silent")}${over("well")}
source: reader is well extend { measure: revenue is id.sum() }`,
         KEY[1],
         LATE,
      );
      const both = { silent: "built", well: "built" };
      expect(await build(LATE)).toEqual(both);
      const before = await ask(BY_READER, LATE);
      expect(before).toMatchObject({ servedFrom: "extract" });

      // As a plan ends whose waits were used up before it came to `well`.
      const waits = spyOn(
         ExtractPlanWaits.prototype,
         "ownRead",
      ).mockImplementation(async ({ queryName }) => {
         throw queryName === "well"
            ? new NotAskedYetError(queryName, 60_000)
            : new DescribeTimeoutError(queryName, 30_000);
      });
      try {
         held.release({
            environmentName: "e1",
            packageName: LATE,
            versionId: KEY[1],
         });
         unloadVersion(x.environment, LATE, KEY[1]);
         expect(await build(LATE)).toEqual({
            silent: "source_refused",
            well: "source_refused",
         });
         expect(await ask(BY_READER, LATE)).toEqual(before);
      } finally {
         waits.mockRestore();
      }
      expect(await build(LATE)).toEqual(both);
   }, 300_000);

   it("keeps its copy through a run of everything while what its SQL reads is away, builds the others, and is built once it is back", async () => {
      const AWAY = "away";
      await x.origin("CREATE TABLE public.leaves AS SELECT 7::bigint AS id");
      await publish(
         `#(extract) into="credible.away_copy"
query: copied is pg.sql("""SELECT id FROM public.leaves""") -> { select: id }
source: reader is copied extend { measure: revenue is id.sum() }
#(extract) into="credible.stays_copy"
query: stays is pg.table('public.others') -> { select: id }
#(materialize)
source: kept is pg.table('public.others') -> { aggregate: n is count() }`,
         KEY[1],
         AWAY,
      );
      const both = { copied: "built", stays: "built", kept: "built" };
      expect(await build(AWAY)).toEqual(both);
      expect(await ask(BY_READER, AWAY)).toMatchObject(FROM_COPY);
      const { physicalTableName: copy } = await entryOf(
         "credible.away_copy",
         AWAY,
      );

      // As a server that has just started, which remembers no read.
      const read = BaseConnection.prototype.fetchSchemaForSQLStruct;
      const reads = spyOn(
         BaseConnection.prototype,
         "fetchSchemaForSQLStruct",
      ).mockImplementation(function (this: BaseConnection, text, options) {
         return read.call(this, text, {
            ...options,
            refreshTimestamp: nextRefreshTimestamp(),
         });
      });
      // Away before the version is first loaded, which would add what it lacks.
      await x.origin("ALTER TABLE public.leaves RENAME TO leaves_away");
      await asLeftBy("0.30.0", AWAY, ({ kind }) => kind === "sql", {
         holdsExtractInputs: undefined,
      });
      // No other release's saves are read.
      dropSaves();
      held.release({
         environmentName: "e1",
         packageName: AWAY,
         versionId: KEY[1],
      });
      unloadVersion(x.environment, AWAY, KEY[1]);
      const refusalOf = async (name: string) =>
         (await now(AWAY)).getExtractPlan().find(({ table }) => table === name)
            ?.refusal;
      expect(await refusalOf("away_copy")).toMatchObject({
         undecided: "build",
      });
      expect(await build(AWAY)).toEqual({
         copied: "source_refused",
         stays: "built",
         kept: "built",
      });
      expect(await entryOf("credible.away_copy", AWAY)).toMatchObject({
         physicalTableName: copy,
      });

      await x.origin("ALTER TABLE public.leaves_away RENAME TO leaves");
      expect(await build(AWAY)).toEqual(both);
      expect(await refusalOf("away_copy")).toBeUndefined();
      reads.mockRestore();
      expect(await entryOf("credible.away_copy", AWAY)).toMatchObject({
         physicalTableName: copy!.replace(/__g1$/, "__g2"),
      });

      // One that the package does not declare is not carried.
      const plan = (await now(AWAY)).getExtractPlan();
      const planned = spyOn(
         Package.prototype,
         "getExtractPlan",
      ).mockReturnValue(plan.filter(({ table }) => table === "stays_copy"));
      try {
         expect(await build(AWAY)).toEqual({ stays: "built", kept: "built" });
      } finally {
         planned.mockRestore();
      }
      expect(await entryOf("credible.away_copy", AWAY)).toBeUndefined();
   }, 300_000);

   it("answers the same rows from its copy after a start that has no compiled models and no origin", async () => {
      const LOST = "lost";
      await publish(
         `source: own is pg.table('public.own') extend {
   # label="The number"
   dimension: num is id
}
#(extract) into="credible.lost_copy"
query: copied is own -> { select: num, amount; order_by: num desc }
source: reader is credible.table('lost_copy') extend { measure: revenue is amount.sum() }`,
         KEY[1],
         LOST,
      );
      expect(await build(LOST)).toEqual({ copied: "built" });
      const answers = async () => [
         await ask(BY_READER, LOST),
         await ask("run: copied + { limit: 1 }", LOST),
         await ask("run: copied -> { select: *; limit: 1 }", LOST),
      ];
      // The origin has it last.
      const last = { rows: [expect.stringContaining("20")], ...FROM_COPY };
      const before = await answers();
      expect(before).toMatchObject([
         { rows: [expect.stringContaining("30")], ...FROM_COPY },
         last,
         last,
      ]);

      const own = x.environment.atStart();
      told = {
         malloyConfig: () => {
            const config = own.malloyConfig();
            const lookupConnection = async (name: string) => {
               if (name !== "pg") {
                  return config.connections.lookupConnection(name);
               }
               throw new Error("pg does not answer");
            };
            return new Proxy(config, {
               get: (target, field) => {
                  if (field === "connections") return { lookupConnection };
                  const value = Reflect.get(target, field) as unknown;
                  return typeof value === "function"
                     ? value.bind(target)
                     : value;
               },
            });
         },
      };
      dropSaves();
      try {
         expect(await startAgain(LOST)).toMatchObject({ isCompiled: true });
         expect(await answers()).toEqual(before);
      } finally {
         told = {};
      }
   }, 300_000);

   it("binds extracts that were built, and starts with them again, without comparing one on the main thread", async () => {
      const MANY = "many";
      const compared = spyOn(
         ExtractBinder.prototype as unknown as {
            liveMismatch(): Promise<unknown>;
         },
         "liveMismatch",
      );
      try {
         await publish(
            `#(extract) into="credible.many_first"
query: copied is pg.table('public.own') -> { select: id, amount }
#(extract) into="credible.many_chained"
query: chained is credible.table('many_first') -> { select: amount }
source: reads_first is copied extend { measure: revenue is amount.sum() }
source: reads_chained is credible.table('many_chained') extend { measure: top is amount.max() }
#(materialize)
source: kept is pg.table('public.own') -> { group_by: id; aggregate: n is count() }`,
            KEY[1],
            MANY,
         );
         expect(await build(MANY)).toEqual({
            copied: "built",
            chained: "built",
            kept: "built",
         });
         const answers = async () => [
            await ask("run: reads_first -> { aggregate: revenue }", MANY),
            await ask("run: reads_chained -> { aggregate: top }", MANY),
            await ask("run: kept -> { select: *; order_by: id }", MANY),
         ];
         const before = await answers();
         expect(before).toMatchObject([
            { rows: [expect.stringContaining("30")], ...FROM_COPY },
            { rows: [expect.stringContaining("20")], ...FROM_COPY },
            {
               rows: [expect.anything(), expect.anything()],
               servedFrom: "database",
            },
         ]);
         await held.rebind({
            environmentName: "e1",
            packageName: MANY,
            versionId: KEY[1],
         });
         expect(await answers()).toEqual(before);
         // With its compiled models, and with none.
         await startAgain(MANY);
         expect(await answers()).toEqual(before);
         dropSaves();
         expect(await startAgain(MANY)).toMatchObject({ isCompiled: true });
         expect(await answers()).toEqual(before);
         expect(compared).not.toHaveBeenCalled();
      } finally {
         compared.mockRestore();
      }
   }, 300_000);

   it.each([2, 3, 10])(
      "builds copies of an extract %i deep in one run, and starts with them",
      async (depth) => {
         const name = `deep${depth}`;
         const at = (i: number) => `${name}_${i}`;
         const copies = Array.from(
            { length: depth },
            (_, i) => `#(extract) into="credible.${at(i + 1)}"
query: c${i + 1} is credible.table('${at(i)}') -> { select: * }`,
         );
         await publish(
            `source: last is credible.table('${at(depth)}') extend { measure: revenue is amount.sum() }
${copies.reverse().join("\n")}
#(extract) into="credible.${at(0)}"
query: c0 is pg.table('public.own') -> { select: id, amount }`,
            KEY[1],
            name,
         );
         let since = performance.now();
         const tookLessThan = (ms: number) => {
            expect(performance.now() - since).toBeLessThan(ms);
            since = performance.now();
         };
         expect(await build(name)).toEqual(
            Object.fromEntries(
               Array.from({ length: depth + 1 }, (_, i) => [`c${i}`, "built"]),
            ),
         );
         const answer = () => ask("run: last -> { aggregate: revenue }", name);
         const expected = {
            rows: [expect.stringContaining("30")],
            ...FROM_COPY,
         };
         expect(await answer()).toMatchObject(expected);
         // A build takes some seconds for each. A comparison that waits for itself
         // takes its whole limit, which is longer than what is left here.
         tookLessThan(30_000 + depth * 9_000);
         await startAgain(name);
         expect(await answer()).toMatchObject(expected);
         tookLessThan(30_000);
      },
      300_000,
   );

   it("answers from no copy once its origin's connection leads elsewhere, until it is bound again", async () => {
      const SOLO = "solo";
      await publish(
         `#(extract) into="credible.solo_copy"
query: copied is pg.table('public.others') -> { select: id }
source: reader is copied extend { measure: revenue is id.sum() }`,
         KEY[1],
         SOLO,
      );
      await x.origin("INSERT INTO public.others VALUES (4)");
      expect(await build(SOLO)).toEqual({ copied: "built" });
      for (const name of [KEY[0], SOLO]) {
         expect(await ask(BY_READER, name)).toMatchObject({
            servedFrom: "extract",
         });
      }

      const before = x.environment.listApiConnections();
      await x.origin("CREATE DATABASE held_elsewhere");
      const { promise, resolve } = Promise.withResolvers<void>();
      bindsAfter = promise;
      await x.environment.update({
         name: "e1",
         connections: before.map((each) =>
            each.name === "pg"
               ? {
                    ...each,
                    postgresConnection: {
                       ...each.postgresConnection,
                       databaseName: "held_elsewhere",
                    },
                 }
               : each,
         ),
      });
      // It has no copy to answer from, or its origin's check found no such table there.
      const refuses = {
         refused: {
            message: expect.stringMatching(/EXTRACT_(AWAITING_BUILD|REFUSED)/),
         },
      };
      for (const name of [KEY[0], SOLO]) {
         expect(await ask(BY_READER, name)).toMatchObject(refuses);
      }
      resolve();
      for (const packageName of [KEY[0], SOLO]) {
         await held.rebind({
            environmentName: "e1",
            packageName,
            versionId: KEY[1],
         });
      }
      // The copy is not one of the origin that the connection leads to now.
      for (const name of [KEY[0], SOLO]) {
         expect(await ask(BY_READER, name)).toMatchObject(refuses);
      }

      await x.environment.update({ name: "e1", connections: before });
      for (const name of [KEY[0], SOLO]) {
         const isBack = await pollUntil(async () => {
            const { servedFrom } = (await ask(BY_READER, name)) as {
               servedFrom?: string;
            };
            return servedFrom === "extract";
         }, 30_000);
         expect(isBack).toBe(true);
      }
      await x.origin("DROP DATABASE held_elsewhere WITH (FORCE)");
   }, 300_000);

   it("awaits a build of each extract that reads another one after a release that named those otherwise, and one run builds them in order", async () => {
      const CHAINED = "chained";
      await x.origin(
         "CREATE TABLE public.chained (id bigint, amount numeric(12,2))",
         "INSERT INTO public.chained VALUES (1, 10.00), (2, 20.00)",
      );
      const model = `#(extract) into="credible.base_copy"
query: base is pg.table('public.chained') -> { select: id, amount }
#(extract) into="credible.mid_copy"
query: mid is base -> { select: id, amount }
#(extract) into="credible.top_copy"
query: top is mid -> { select: id, amount }
source: reader is base extend { measure: revenue is amount.sum() }
source: reader2 is mid extend { measure: revenue is amount.sum() }
source: reader3 is top extend { measure: revenue is amount.sum() }

#(materialize)
source: kept is pg.table('public.chained') -> { group_by: id; aggregate: n is count() }`;
      const readers = ["reader", "reader2", "reader3"];
      const answers = () =>
         Promise.all(
            readers.map((reader) =>
               ask(`run: ${reader} -> { aggregate: revenue }`, CHAINED),
            ),
         );
      const addresses = async () =>
         Object.fromEntries(
            (await now(CHAINED))
               .getExtractPlan()
               .map((planned) => [planned.table, planned.address]),
         );
      const KEPT = "run: kept -> { select: *; order_by: id }";
      const all = { base: "built", mid: "built", top: "built" };

      // Every release before this one named an extract by nothing of those it reads.
      const named = extractName.extractPhysicalName;
      const earlier = spyOn(
         extractName,
         "extractPhysicalName",
      ).mockImplementation((input) => named({ ...input, upstreams: [] }));
      let before: Record<string, string>;
      try {
         await publish(model, KEY[1], CHAINED);
         expect(await build(CHAINED)).toEqual({ ...all, kept: "built" });
         const thirty = { rows: [expect.stringContaining("30")], ...FROM_COPY };
         expect(await answers()).toMatchObject([thirty, thirty, thirty]);
         before = await addresses();
      } finally {
         earlier.mockRestore();
      }

      await startAgain(CHAINED);
      const after = await addresses();
      expect(after.base_copy).toBe(before.base_copy);
      expect(after.mid_copy).not.toBe(before.mid_copy);
      expect(after.top_copy).not.toBe(before.top_copy);
      const awaits = {
         refused: {
            name: "SourceRefusedError",
            message: expect.stringContaining("EXTRACT_AWAITING_BUILD"),
         },
      };
      expect(await answers()).toMatchObject([
         { rows: [expect.stringContaining("30")], ...FROM_COPY },
         awaits,
         awaits,
      ]);
      expect(await ask(KEPT, CHAINED)).toMatchObject({
         servedFrom: "database",
      });
      // Neither reads the origin: each is built from the copy under it.
      expect(
         (await now(CHAINED))
            .getExtractPlan()
            .map((planned) => [planned.table, planned.originConnection]),
      ).toEqual([
         ["base_copy", "pg"],
         ["mid_copy", "credible"],
         ["top_copy", "credible"],
      ]);

      // One run: the last has the row that only a build of the first, then of
      // the one over it, brings it. It makes what any run of the package makes.
      await x.origin("INSERT INTO public.chained VALUES (3, 30.00)");
      const upgrade = await build(CHAINED);
      const sixty = { rows: [expect.stringContaining("60")], ...FROM_COPY };
      expect(await answers()).toMatchObject([sixty, sixty, sixty]);
      expect(await addresses()).toEqual(after);
      expect(await build(CHAINED)).toEqual(upgrade);
      expect(upgrade).toEqual({ ...all, kept: "built" });

      // Back on the earlier release, which names them as before: what this one
      // built for a chained extract is not its table, so that awaits a build there.
      const back = spyOn(extractName, "extractPhysicalName").mockImplementation(
         (input) => named({ ...input, upstreams: [] }),
      );
      try {
         await startAgain(CHAINED);
         expect(await addresses()).toEqual(before);
         expect(await answers()).toMatchObject([sixty, awaits, awaits]);
         expect(await ask(KEPT, CHAINED)).toMatchObject({
            servedFrom: "database",
         });
      } finally {
         back.mockRestore();
      }
      // And on this one again: its run still stands.
      await startAgain(CHAINED);
      expect(await answers()).toMatchObject([sixty, sixty, sixty]);
   }, 300_000);

   it("awaits that build in each version that is served, also where the latest has built the same extract", async () => {
      const TWO = "chained_twice";
      await x.origin(
         "CREATE TABLE public.chained_twice (id bigint, amount numeric(12,2))",
         "INSERT INTO public.chained_twice VALUES (1, 10.00), (2, 20.00)",
      );
      const model = (where: string) => `#(extract) into="credible.under_copy"
query: under is pg.table('public.chained_twice') -> { select: id, amount }
#(extract) into="credible.over_copy"
query: over is under -> { select: id, amount${where} }
#(extract) into="credible.same_copy"
query: same is under -> { select: id, amount }
source: reader is over extend { measure: revenue is amount.sum() }
source: reader_same is same extend { measure: revenue is amount.sum() }`;
      const OLDER = KEY[1];
      const NEWER = "1.1.0";
      /** Of the version's own chained extract, and of the one that both versions have. */
      const answers = async (version: string) => [
         await ask("run: reader -> { aggregate: revenue }", TWO, version),
         await ask("run: reader_same -> { aggregate: revenue }", TWO, version),
      ];
      const awaits = {
         refused: {
            name: "SourceRefusedError",
            message: expect.stringContaining("EXTRACT_AWAITING_BUILD"),
         },
      };
      const thirty = { rows: [expect.stringContaining("30")], ...FROM_COPY };
      const twenty = { rows: [expect.stringContaining("20")], ...FROM_COPY };
      const all = { under: "built", over: "built", same: "built" };

      const named = extractName.extractPhysicalName;
      const earlier = spyOn(
         extractName,
         "extractPhysicalName",
      ).mockImplementation((input) => named({ ...input, upstreams: [] }));
      try {
         // Each is built while it is the latest: a run builds the latest alone.
         await publish(model(""), OLDER, TWO);
         expect(await buildOf(OLDER, TWO)).toEqual(all);
         await publish(model("; where: id > 1"), NEWER, TWO);
         expect(await buildOf(NEWER, TWO)).toEqual(all);
         expect(await answers(OLDER)).toMatchObject([thirty, thirty]);
         expect(await answers(NEWER)).toMatchObject([twenty, thirty]);
      } finally {
         earlier.mockRestore();
      }

      await startAgain(TWO, OLDER);
      await startAgain(TWO, NEWER);
      expect(await answers(OLDER)).toMatchObject([awaits, awaits]);
      expect(await answers(NEWER)).toMatchObject([awaits, awaits]);

      // A run of the latest binds what it built to the latest alone.
      expect(await buildOf(NEWER, TWO)).toEqual(all);
      expect(await answers(NEWER)).toMatchObject([twenty, thirty]);
      expect(await answers(OLDER)).toMatchObject([awaits, awaits]);

      // The older one is built as any version that is not the latest: by
      // instructions that name its tables, and a bind of what they made.
      const planned = (await now(TWO, OLDER)).getExtractPlan();
      const run = await runToSettled(
         x.service,
         x.repository,
         "e1",
         TWO,
         120_000,
         {
            versionId: VersionRef.parse(OLDER),
            buildInstructions: planned.map(({ address, destination }) => ({
               sourceEntityId: address,
               materializedTableId: `${address}-g9`,
               physicalTableName: `${address}__g9`,
               destination: destination!.name,
               generation: 9,
               extract: {},
            })),
         } as never,
      );
      expect([run.status, run.error ?? null]).toEqual([
         "MANIFEST_FILE_READY",
         null,
      ]);
      expect(
         await held.rebind(
            { environmentName: "e1", packageName: TWO, versionId: OLDER },
            {
               tables: {
                  from: "runs",
                  tables: {},
                  extracts: run.manifest!.entries,
               },
            } as never,
         ),
      ).toBeUndefined();
      expect(await answers(OLDER)).toMatchObject([thirty, thirty]);
   }, 300_000);

   it.each([
      ["with no freshness", ""],
      ["with a freshness window", ' freshness.window="1h"'],
   ])(
      "is built again by a host from the plan, and answers once the host binds it, after a release that named its chained extracts otherwise, %s",
      async (_, freshness) => {
         const HOSTED = freshness ? "hosted_fresh" : "hosted_plain";
         const origin = `public.${HOSTED}`;
         await x.origin(
            `CREATE TABLE ${origin} (id bigint, amount numeric(12,2))`,
            `INSERT INTO ${origin} VALUES (1, 10.00), (2, 20.00)`,
         );
         const model = `#(extract) into="credible.k0"${freshness}
query: c0 is pg.table('${origin}') -> { select: id, amount }
#(extract) into="credible.k1"${freshness}
query: c1 is c0 -> { select: id, amount }
#(extract) into="credible.k2"${freshness}
query: c2 is c1 -> { select: id, amount }
#(extract) into="credible.k3"${freshness}
query: c3 is credible.table('k2') -> { select: id, amount }
source: r0 is c0 extend { measure: revenue is amount.sum() }
source: r1 is c1 extend { measure: revenue is amount.sum() }
source: r2 is c2 extend { measure: revenue is amount.sum() }
source: r3 is c3 extend { measure: revenue is amount.sum() }`;
         const TABLES = ["k0", "k1", "k2", "k3"];
         const answers = () =>
            Promise.all(
               TABLES.map((_, i) =>
                  ask(`run: r${i} -> { aggregate: revenue }`, HOSTED),
               ),
            );
         const plan = async () => {
            const planned = (await now(HOSTED)).getExtractPlan();
            return TABLES.map(
               (table) => planned.find((each) => each.table === table)!,
            );
         };
         type Entries = Record<string, ManifestEntry>;
         /** A host's run: it names a generation of each address of the plan, in the plan's order. */
         const hostRun = async (generation: number): Promise<Entries> => {
            const run = await runToSettled(
               x.service,
               x.repository,
               "e1",
               HOSTED,
               120_000,
               {
                  versionId: VersionRef.parse(KEY[1]),
                  buildInstructions: (await plan()).map(
                     ({ address, destination }) => ({
                        sourceEntityId: address,
                        materializedTableId: `${address}-g${generation}`,
                        physicalTableName: `${address}__g${generation}`,
                        destination: destination!.name,
                        generation,
                        extract: {},
                     }),
                  ),
               } as never,
            );
            expect([
               run.status,
               run.error ?? null,
               run.manifest?.failures ?? {},
            ]).toEqual(["MANIFEST_FILE_READY", null, {}]);
            return run.manifest!.entries as unknown as Entries;
         };
         /** The host binds the entries of its manifest. */
         const bind = async (extracts: Entries) => {
            const error = await held.rebind(
               {
                  environmentName: "e1",
                  packageName: HOSTED,
                  versionId: KEY[1],
               },
               { tables: { from: "runs", tables: {}, extracts } } as never,
            );
            expect(error).toBeUndefined();
         };
         const of = (rows: string) => ({
            rows: [expect.stringContaining(rows)],
            ...FROM_COPY,
         });
         const awaits = {
            refused: {
               name: "SourceRefusedError",
               message: expect.stringContaining("EXTRACT_AWAITING_BUILD"),
            },
         };

         // Every release before this one named an extract by nothing of those it reads.
         const named = extractName.extractPhysicalName;
         const earlier = spyOn(
            extractName,
            "extractPhysicalName",
         ).mockImplementation((input) => named({ ...input, upstreams: [] }));
         let before: string[];
         let old: Entries;
         try {
            await publish(model, KEY[1], HOSTED);
            before = (await plan()).map(({ address }) => address);
            old = await hostRun(1);
            await bind(old);
            expect(await answers()).toMatchObject(TABLES.map(() => of("30")));
         } finally {
            earlier.mockRestore();
         }

         await startAgain(HOSTED);
         await bind(old);
         const planned = await plan();
         const after = planned.map(({ address }) => address);
         expect(after[0]).toBe(before[0]);
         for (const i of [1, 2, 3]) expect(after[i]).not.toBe(before[i]);
         // Each is planned over the new copy of the one before it.
         expect(
            planned.map(({ upstreamAddresses }) => upstreamAddresses),
         ).toEqual([
            {},
            { "credible.k0": after[0] },
            { "credible.k1": after[1] },
            { "credible.k2": after[2] },
         ]);
         for (const i of [1, 2, 3]) {
            expect(planned[i].sql).toContain(after[i - 1]);
         }
         expect(await answers()).toMatchObject([
            of("30"),
            awaits,
            awaits,
            awaits,
         ]);

         // One run from the new plan builds all four, each after the one it reads:
         // the last has the row that only a build of each one under it brings it.
         await x.origin(`INSERT INTO ${origin} VALUES (3, 30.00)`);
         const built = await hostRun(2);
         expect(Object.keys(built).sort()).toEqual([...after].sort());
         expect(
            after.map(
               (address) =>
                  (built[address].extract as { upstreams?: unknown }).upstreams,
            ),
         ).toEqual([
            undefined,
            [{ kind: "extract", target: "credible.k0", generation: 2 }],
            [{ kind: "extract", target: "credible.k1", generation: 2 }],
            [{ kind: "extract", target: "credible.k2", generation: 2 }],
         ]);
         // Not bound yet: the host has the entries, and a run of its own binds none.
         expect((await answers()).slice(1)).toMatchObject([
            awaits,
            awaits,
            awaits,
         ]);
         await bind(built);
         expect(await answers()).toMatchObject(TABLES.map(() => of("60")));

         // Back on the earlier release: its tables are still there, and the host
         // binds its earlier manifest again.
         const back = spyOn(
            extractName,
            "extractPhysicalName",
         ).mockImplementation((input) => named({ ...input, upstreams: [] }));
         try {
            await startAgain(HOSTED);
            await bind(built);
            expect((await answers()).slice(1)).toMatchObject([
               awaits,
               awaits,
               awaits,
            ]);
            await bind(old);
            expect(await answers()).toMatchObject(TABLES.map(() => of("30")));
         } finally {
            back.mockRestore();
         }
      },
      300_000,
   );

   it.each(Object.entries(REFINED))(
      "is refused for %s, at a publish and when its lost file is made again",
      async (_, refined) => {
         await x.origin(
            "ALTER TABLE public.orders ALTER amount TYPE numeric(12,2) USING amount::numeric",
            'ALTER TABLE "extract target".held_copy ALTER id TYPE bigint USING id::bigint',
         );
         const REASON = "extract-refined";
         const thrownBy = (run: Promise<unknown>) =>
            run.then(() => "It was served.", String);
         expect(await thrownBy(publish(refined, "2.0.0"))).toContain(REASON);
         expect(held.all().map((each) => each.row.versionId)).not.toContain(
            "2.0.0",
         );

         const folder = folderWith(refined, KEY[1]);
         told = { folderOf: async () => folder };
         dropSaves();
         held.release({
            environmentName: "e1",
            packageName: KEY[0],
            versionId: KEY[1],
         });
         unloadVersion(x.environment, ...KEY);
         expect(await thrownBy(now())).toContain(REASON);
      },
      300_000,
   );
});
