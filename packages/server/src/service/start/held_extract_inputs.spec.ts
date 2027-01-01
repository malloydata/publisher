// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every table that an extract's own query reads is an input of its version, with
 * every column that the query needs (docs/inputs.md, §2). The readers of an extract
 * compile over its target, so nothing else in the version need read the origin: of a
 * column that the contract lacks, a change would go unseen.
 */

import { BaseConnection } from "@malloydata/malloy/connection";
import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   BuildPlanRefreshingError,
   InputCheckPendingError,
   SourceRefusedError,
} from "../../errors";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { answerTo } from "../../test_helpers/every_query";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unloadVersion } from "../../test_helpers/unload_version";
import { sha256Hex } from "../address/digest";
import type { WholeSaves } from "../compile/saves/whole_saves";
import { parsePackageName } from "../core/identity";
import { managedSchemas } from "../connections/connection_type";
import { DUCKLAKE } from "../connections/types/ducklake";
import { setInputCheckModeForTests } from "../inputs/binding_check";
import type { VersionContract } from "../inputs/contract";
import { nextRefreshTimestamp } from "../inputs/schema_reader";
import { inputKey } from "../model/ir/column_reads";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";

const TABLES = [
   "CREATE OR REPLACE TABLE raw AS SELECT 1 AS id, 7 AS account_id, 2.5 AS amount, 0.5 AS tax, 'open' AS status, DATE '2026-01-01' AS placed, 'z' AS unread",
   "CREATE OR REPLACE TABLE accounts AS SELECT 7 AS account_id, 'west' AS region, 'gold' AS tier, true AS active, 'z' AS unread",
];
/** An extract names its tables in full. */
const RAW = "main.raw";
const ACCOUNTS = "main.accounts";
const ORDERS = `source: accounts is warehouse.table('main.accounts') extend {
   primary_key: account_id
   where: active
}
source: raw_orders is warehouse.table('main.raw') extend {
   join_one: accounts with account_id
   dimension: gross is amount + tax
}
`;
const QUERY = `-> {
      where: status = 'open', accounts.tier = 'gold'
      select: id, gross, region is accounts.region
   }`;
/** Outputs, the operands of one, the join's key, and a filter's column that is in no output. */
const NEEDED = {
   [RAW]: ["account_id", "amount", "id", "status", "tax"],
   [ACCOUNTS]: ["account_id", "active", "region", "tier"],
};
const ONE = { [RAW]: ["amount", "id", "status", "tax"] };
/** An extract over a table that no source of the package reads. */
const IN_PLACE = `#(extract) into="lake.orders_x"
source: orders_x is warehouse.table('main.raw') -> {
   where: status = 'open'
   select: id, gross is amount + tax
}
`;
const JOINED = `${ORDERS}
#(extract) into="lake.orders_x"
query: orders_extract is raw_orders ${QUERY}
`;
/** The same extract by each way to declare one. */
const FORMS: Record<
   string,
   { text: string; index?: string; needed: Record<string, string[]> }
> = {
   "a named query": { text: JOINED, needed: NEEDED },
   "a source written as a query over sources that are not exported": {
      text: `${ORDERS}
#(extract) into="lake.orders_x"
source: orders_x is raw_orders ${QUERY} extend { measure: n is count() }
`,
      index: 'import "m.malloy"\nexport { orders_x }\n',
      needed: NEEDED,
   },
   "a source over a table in place": { text: IN_PLACE, needed: ONE },
   "a view": {
      text: `source: raw_orders is warehouse.table('main.raw') extend {
   #(extract) into="lake.orders_x"
   view: open_orders is {
      where: status = 'open'
      select: id, gross is amount + tax
   }
}
`,
      needed: ONE,
   },
   "a second stage": {
      text: `#(extract) into="lake.orders_x"
source: orders_x is warehouse.table('main.raw') -> {
   where: status = 'open'
   group_by: account_id
   aggregate: gross is sum(amount + tax)
} -> { select: gross }
`,
      needed: { [RAW]: ["account_id", "amount", "status", "tax"] },
   },
};

const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const MISMATCH = "load-type-field-mismatch";
const UNCHECKED = "load-extract-unchecked";

let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];
/** Whether a plan asks for the types of an extract's target, as 0.31.0 to 0.32.6 do. */
let asksForTargets: boolean;

beforeEach(async () => {
   lake = await fileLake();
   // The managed connection, of which these specs read no copy.
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`,
         );
         return true;
      },
   );
   asksForTargets = false;
   stand = await heldServer(
      (makeSaves) => async (request) => {
         const saves = (await makeSaves(request)) as WholeSaves;
         if (!asksForTargets) return saves;
         return {
            ...saves,
            askedTables: saves.askedTables.map(({ ofExtract, ...table }) => ({
               ...table,
               ...(ofExtract && { untyped: true as const }),
            })),
         };
      },
      undefined,
      [
         { ...lake.destination, managed: true } as never,
         {
            name: "other",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ],
   );
   await environment().update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
   // An extract reads no DuckDB connection that has `setupSQL`, which this one has.
   const own = environment().extractEnvironment();
   const extracts = spyOn(environment(), "extractEnvironment").mockReturnValue({
      ...own,
      connections: () =>
         own.connections!().map((each) =>
            each.name === "warehouse"
               ? { ...each, duckdbConnection: {} }
               : each,
         ),
   });
   restores = [attach, extracts].map((spy) => () => spy.mockRestore());
   await change(...TABLES);
});
afterEach(async () => {
   await stand.close();
   for (const restore of restores) restore();
   lake.restore();
});

const environment = () => stand.server.environment;
const versions = () => environment().getVersionService()!;
const loaded = async () => (await versions().getLoaded(...KEY))!.loaded;

async function change(...statements: string[]): Promise<void> {
   for (const sql of statements) await stand.server.warehouse.runSQL(sql);
   stand.server.forgetSchemas();
}

/** Loads it as a start does. */
async function startAgain(): Promise<Package> {
   stand.held.release(NAME);
   unloadVersion(environment(), ...KEY);
   return loaded();
}

const publish = (text: string, index?: string) =>
   stand.server.publish({
      "m.malloy": text,
      ...(index === undefined ? {} : { "index.malloy": index }),
   });

/** `contract` as a host names it for the version. */
async function hosted(contract: VersionContract) {
   const row = await versions().getVersion(...KEY);
   const location = path.join(
      await versions().folderPath(row),
      "..",
      "hosts-contract.json",
   );
   const file = JSON.stringify({
      schema: { ...contract, capturedAt: "2026-01-01T00:00:00.000Z" },
   });
   fs.writeFileSync(location, file);
   return { contract: { location, hash: sha256Hex(file) } };
}

/**
 * The version of `text` under its own contract as `edit` leaves it, named by its
 * host while `raw` is away: what the contract lacks is read as soon as it can be.
 */
async function under(
   text: string,
   edit: (contract: VersionContract) => Partial<VersionContract>,
): Promise<Package> {
   const contract = (await publish(text)).getInputContract()!;
   const inputs = await hosted({ ...contract, ...edit(contract) });
   await change("ALTER TABLE raw RENAME TO raw_away");
   const row = await versions().getVersion(...KEY);
   await environment().reloadVersionInputs("pkg", row, inputs);
   return startAgain();
}

const lacking =
   (...handles: string[]) =>
   ({ inputs }: VersionContract) => ({
      inputs: inputs.filter(({ handle }) => !handles.includes(handle)),
   });

const warnings = (pkg: Package) =>
   (pkg.getPackageMetadata().warnings ?? []).filter(
      ({ code }) => code === UNCHECKED,
   );

/** Why each extract is not built, by code; undefined where it is. */
async function refusals(pkg: Package): Promise<(string | undefined)[]> {
   const codes: (string | undefined)[] = [];
   for (const planned of pkg.getExtractPlan()) {
      expect(planned.refusal).toBeUndefined();
      const refusal = await pkg.extractBuildRefusal(planned);
      codes.push(
         refusal instanceof SourceRefusedError
            ? refusal.finding.code
            : refusal?.message,
      );
   }
   return codes;
}

/** The columns that the contract holds of each table. */
const columnsOf = ({ inputs }: VersionContract) =>
   Object.fromEntries(
      inputs.map(({ handle, columns }) => [
         handle,
         columns.map(({ name }) => name).sort(),
      ]),
   );

for (const [form, { text, index, needed }] of Object.entries(FORMS)) {
   it(`are held of an extract that is ${form}`, async () => {
      const pkg = await publish(text, index);
      expect(warnings(pkg)).toEqual([]);
      expect(await refusals(pkg)).toEqual([undefined]);
      const held = columnsOf(pkg.getInputContract()!);
      for (const [table, columns] of Object.entries(needed)) {
         // More may be held (a source read whole), never less.
         expect({ table, columns: held[table] }).toEqual({
            table,
            columns: expect.arrayContaining(columns),
         });
      }
   }, 60_000);
}

it("are the whole output of an `.sql()` origin", async () => {
   const pkg = await publish(`#(extract) into="lake.orders_x"
source: orders_x is warehouse.sql("""SELECT id, amount, status FROM raw""") -> {
   where: status = 'open'
   select: id
}
`);
   const sql = pkg
      .getInputContract()!
      .inputs.find(({ kind }) => kind === "sql");
   expect(sql?.columns.map(({ name }) => name)).toEqual([
      "id",
      "amount",
      "status",
   ]);
}, 60_000);

it("are held of one extract that another reads, at its publish and at a later start, which asks no database", async () => {
   const published = await publish(`${IN_PLACE}
#(extract) into="lake.gross_x"
source: gross_x is orders_x -> { select: gross }
`);
   const reads = spyOn(BaseConnection.prototype, "fetchSchemaForTables");
   restores.push(() => reads.mockRestore());
   for (const pkg of [published, await startAgain()]) {
      expect(warnings(pkg)).toEqual([]);
      if (pkg !== published) expect(reads).not.toHaveBeenCalled();
      expect(await refusals(pkg)).toEqual([undefined, undefined]);
   }
}, 60_000);

for (const [how, sql, code] of [
   ["has another type", "SELECT * REPLACE (3 AS status) FROM raw", MISMATCH],
   ["is text", "SELECT * REPLACE ('x' AS amount) FROM raw", MISMATCH],
   // No field of the source is the column itself, so it is not said to be gone.
   ["is gone", "SELECT * EXCLUDE amount FROM raw", MISMATCH],
]) {
   it(`refuse the build once a column that the query reads ${how}, and plan it all the same`, async () => {
      await publish(IN_PLACE);
      await change(`CREATE OR REPLACE TABLE raw AS ${sql}`);
      expect(await refusals(await startAgain())).toEqual([code]);
   }, 60_000);
}

for (const [beside, broken] of [
   ["", {}],
   [
      ", beside a file that does not compile",
      { "broken.malloy": "source: broken is nowhere\n" },
   ],
] as const) {
   it(`leave a live source alone that does not read the column that changed${beside}`, async () => {
      const live = `${IN_PLACE}
source: live is warehouse.table('main.raw') extend { except: status }
source: shows is warehouse.table('main.raw')
source: filters is warehouse.table('main.raw') extend { where: status = 'open' } extend { except: status }
`;
      // An earlier server accepted a version one of whose files does not compile.
      const folder = path.join(stand.directory, "source");
      writePackageFiles(
         folder,
         { "m.malloy": live, ...broken },
         { manifest: { name: "pkg", version: "1.0.0" } },
      );
      await versions().publish(
         "pkg",
         (to) => fs.promises.cp(folder, to, { recursive: true }),
         { sourceLocation: folder, promotion: "on-publish", accepted: true },
      );
      await change(
         "CREATE OR REPLACE TABLE raw AS SELECT * REPLACE (3 AS status) FROM raw",
      );
      const pkg = await startAgain();
      expect(await refusals(pkg)).toEqual([MISMATCH]);
      const ask = (source: string) =>
         withModel(pkg, "m.malloy", (model) =>
            answerTo(model!, `run: ${source} -> { select: id }`),
         );
      expect(await ask("live")).toMatchObject({ rows: ['{"id":1}'] });
      for (const source of ["shows", "filters"]) {
         expect(JSON.stringify(await ask(source))).toContain(
            "SourceRefusedError",
         );
      }
   }, 60_000);
}

it("refuse a live source and the build where a column that both read changed", async () => {
   await publish(`${IN_PLACE}
source: live is warehouse.table('main.raw') extend { except: status }
`);
   await change(
      "CREATE OR REPLACE TABLE raw AS SELECT * REPLACE ('a' AS id) FROM raw",
   );
   const pkg = await startAgain();
   expect(await refusals(pkg)).toEqual([MISMATCH]);
   const answer = await withModel(pkg, "m.malloy", (model) =>
      answerTo(model!, "run: live -> { select: id }"),
   );
   expect(JSON.stringify(answer)).toContain("SourceRefusedError");
}, 60_000);

it("are held of a table with a column whose type a contract cannot store, which is checked and built", async () => {
   const fetch = BaseConnection.prototype.fetchSchemaForTables;
   const odd = spyOn(
      BaseConnection.prototype,
      "fetchSchemaForTables",
   ).mockImplementation(async function (
      this: BaseConnection,
      ...[tables, options]: Parameters<typeof fetch>
   ) {
      const answer = await fetch.call(this, tables, options);
      for (const [key, schema] of Object.entries(answer.schemas)) {
         answer.schemas[key] = {
            ...schema,
            fields: schema.fields.map((field) =>
               field.name === "unread"
                  ? { name: "unread", type: "sql native", rawType: "odd;type" }
                  : field,
            ),
         };
      }
      return answer;
   });
   restores.push(() => odd.mockRestore());
   const published = await publish(IN_PLACE);
   expect(odd).toHaveBeenCalled();
   for (const pkg of [published, await startAgain()]) {
      const contract = pkg.getInputContract()!;
      expect(contract.unstorable).toBeUndefined();
      expect(contract.inputs.map(({ handle }) => handle)).toContain(RAW);
      expect(warnings(pkg)).toEqual([]);
      expect(await refusals(pkg)).toEqual([undefined]);
   }
   await change(
      "CREATE OR REPLACE TABLE raw AS SELECT * REPLACE (3 AS status) FROM raw",
   );
   expect(await refusals(await startAgain())).toEqual([MISMATCH]);
}, 60_000);

it("are named by a warning while a contract from before 0.30.1 lacks them, and the extract is built", async () => {
   const pkg = await under(IN_PLACE, (contract) => ({
      ...lacking(RAW)(contract),
      holdsExtractInputs: undefined,
   }));
   expect(warnings(pkg)).toMatchObject([
      {
         subject: "orders_x",
         message: expect.stringContaining("Its builds run without that check"),
      },
   ]);
   expect(await refusals(pkg)).toEqual([undefined]);
   await change("ALTER TABLE raw_away RENAME TO raw");
   expect(warnings(await startAgain())).toEqual([]);
}, 60_000);

it("are named where the contract could not store their types, and the others are checked", async () => {
   const unstorable = [{ connectionName: "warehouse", handle: RAW }];
   const pkg = await under(JOINED, (contract) => ({
      ...lacking(RAW)(contract),
      unstorable: unstorable as VersionContract["unstorable"],
   }));
   expect(warnings(pkg)).toMatchObject([
      { message: expect.stringMatching(/"main.raw".*could not store/) },
   ]);
   expect(await refusals(pkg)).toEqual([undefined]);
   await change(
      "CREATE OR REPLACE TABLE accounts AS SELECT * REPLACE (3 AS tier) FROM accounts",
   );
   expect(await refusals(await startAgain())).toEqual([MISMATCH]);
   await change("ALTER TABLE raw_away RENAME TO raw");
   expect(warnings(await startAgain())).toEqual([]);
}, 60_000);

for (const [how, text, handles, unstorable] of [
   ["it", IN_PLACE, [RAW], undefined],
   [
      "it, and a list of what it could not store that names nothing",
      IN_PLACE,
      [RAW],
      [{}],
   ],
   [
      "one beside another that it could not store",
      JOINED,
      [RAW, ACCOUNTS],
      [{ connectionName: "warehouse", handle: RAW }],
   ],
] as const) {
   it(`refuse the build while the contract lacks ${how} for no reason that it gives`, async () => {
      const pkg = await under(text, (contract) => ({
         ...lacking(...handles)(contract),
         unstorable: unstorable as unknown as VersionContract["unstorable"],
      }));
      expect(warnings(pkg)).toMatchObject([
         { message: expect.stringContaining("Its builds are refused") },
      ]);
      expect(await refusals(pkg)).toEqual([UNCHECKED]);
      await change("ALTER TABLE raw_away RENAME TO raw");
      const again = await startAgain();
      expect(warnings(again)).toEqual([]);
      expect(await refusals(again)).toEqual([undefined]);
   }, 60_000);
}

it("stay planned after a publish of another version is refused while the table is away, and a run says why it builds nothing", async () => {
   await under(IN_PLACE, lacking(RAW));
   await expect(
      stand.server.publish(
         { "m.malloy": `${IN_PLACE}\n// two\n` },
         { version: "2.0.0" },
      ),
   ).rejects.toThrow("not published");
   const pkg = await startAgain();
   expect(pkg.getExtractPlan()).toHaveLength(1);
   expect(warnings(pkg)).toMatchObject([{ subject: "orders_x" }]);
   const { status, built } = await stand.server.build();
   expect({ status, built }).toEqual({ status: "FAILED", built: [] });
   const store = stand.server.store as unknown as ResourceRepository;
   const [run] = await store.listMaterializations("env-1", "pkg");
   // The file, and the table that its extract reads. No word of a copy that was never built.
   expect(run!.error).toMatch(
      /m\.malloy: The columns of extract target "orders_x" on connection lake are not known\. .*Table with name raw does not exist/s,
   );
   expect(run!.error).not.toContain('Table "orders_x"');
}, 90_000);

it("are said to be away where a SQL text reads them, at a start, until they are back", async () => {
   await under(
      `#(extract) into="lake.orders_x"
query: orders_x is warehouse.sql("""SELECT id FROM raw""") -> { select: id }
`,
      ({ inputs }) => ({ inputs: inputs.filter(({ kind }) => kind !== "sql") }),
   );
   // As a server that has just started, which remembers no read.
   const read = BaseConnection.prototype.fetchSchemaForSQLStruct;
   const reads = spyOn(
      BaseConnection.prototype,
      "fetchSchemaForSQLStruct",
   ).mockImplementation(function (this: BaseConnection, text, options) {
      return read.call(this, text, {
         ...options,
         // Later than every read before it: the server's own may be ahead of the clock.
         refreshTimestamp: nextRefreshTimestamp(),
      });
   });
   restores.push(() => reads.mockRestore());
   const pkg = await startAgain();
   expect(pkg.getExtractPlan()).toMatchObject([
      { table: "orders_x", refusal: { undecided: "build" } },
   ]);
   expect(pkg.getPackageMetadata().warnings).toContainEqual(
      expect.objectContaining({
         code: "extract-refused",
         message: expect.stringContaining("could not be read"),
      }),
   );
   await change("ALTER TABLE raw_away RENAME TO raw");
   await pkg.planUndecidedExtracts();
   expect(pkg.getExtractPlan()[0].refusal).toBeUndefined();
}, 90_000);

it("refuse the build where what the query reads could not be read", async () => {
   const pkg = await publish(IN_PLACE);
   const { inputs, ...planned } = pkg.getExtractPlan()[0];
   expect(inputs).toHaveLength(1);
   expect(await pkg.extractBuildRefusal(planned)).toMatchObject({
      finding: { code: UNCHECKED },
   });
}, 60_000);

it("refuse the build in a package with no version, once the connection of one of them changed", async () => {
   const folder = path.join(fs.realpathSync(stand.directory), "source");
   writePackageFiles(
      folder,
      {
         "m.malloy": `${IN_PLACE}
source: elsewhere is other.sql("SELECT 1 AS id")
`,
      },
      { manifest: { name: "dev" } },
   );
   await environment().setLiveRoot("dev", folder);
   await environment().addPackage("dev");
   const pkg = await environment().getPackage(parsePackageName("dev"));
   expect(await refusals(pkg)).toEqual([undefined]);
   const [{ inputs, ...planned }] = pkg.getExtractPlan();
   expect(inputs).toHaveLength(1);
   // While every connection is as it was, what it reads need not be told.
   expect(await pkg.extractBuildRefusal(planned)).toBeUndefined();

   const own = environment().checkedConnections.bind(environment());
   let edits = 1_000;
   /** The settings of one connection, as an edit leaves them. */
   let edited: { name: string; type: string; destination?: string };
   const settings = spyOn(
      environment(),
      "checkedConnections",
   ).mockImplementation(() => ({
      ...own(),
      edits: () => edits,
      settings: (name) => {
         const now = own().settings(name);
         if (!now || name !== edited.name) return now;
         const { type, destination } = edited;
         return {
            config: { ...now.config, type } as typeof now.config,
            editedAt: now.editedAt,
            ...(destination && {
               movesTo: () => ({
                  connection: name,
                  destination,
                  schemas: managedSchemas(["main"]),
               }),
            }),
         };
      },
   }));
   restores.push(() => settings.mockRestore());
   const after = (edit: typeof edited) => {
      edited = edit;
      edits++;
      return refusals(pkg);
   };

   expect(
      await after({ name: "warehouse", type: "ducklake", destination: "q" }),
   ).toEqual(["load-table-resolves-elsewhere"]);
   // What it reads could not be told.
   expect(await pkg.extractBuildRefusal(planned)).toBeInstanceOf(
      InputCheckPendingError,
   );
   expect(await after({ name: "warehouse", type: "mysql" })).toEqual([
      "load-table-unreadable",
   ]);
   expect(await after({ name: "other", type: "mysql" })).toEqual([undefined]);
   expect(pkg.changedConnections()).toEqual(["other"]);
   expect(await after({ name: "warehouse", type: "duckdb" })).toEqual([
      undefined,
   ]);
}, 60_000);

for (const mode of ["enforce", "observe"] as const) {
   it(`refuse the build of a version where a name leads elsewhere, also by a plan made since, under ${mode}`, async () => {
      const pkg = await publish(IN_PLACE);
      const [planned] = pkg.getExtractPlan();
      const refusalOver = async (handle: string) => {
         const refusal = await pkg.extractBuildRefusal({
            ...planned,
            inputs: [inputKey("warehouse", handle)],
         });
         return refusal instanceof SourceRefusedError
            ? refusal.finding.code
            : refusal;
      };
      setInputCheckModeForTests(mode);
      restores.push(() => setInputCheckModeForTests(undefined));
      expect(await refusalOver(RAW)).toBeUndefined();

      const own = environment().checkedConnections.bind(environment());
      const settings = spyOn(
         environment(),
         "checkedConnections",
      ).mockImplementation(() => ({
         ...own(),
         edits: () => 1_000,
         settings: (name) => {
            const now = own().settings(name);
            if (!now || name !== "warehouse") return now;
            return {
               config: { ...now.config, type: "ducklake" as const },
               editedAt: now.editedAt,
               movesTo: () => ({
                  connection: name,
                  destination: "q",
                  schemas: managedSchemas(["main"]),
               }),
            };
         },
      }));
      restores.push(() => settings.mockRestore());
      for (const handle of [RAW, `q.${RAW}`]) {
         expect(await refusalOver(handle)).toBe(
            "load-table-resolves-elsewhere",
         );
      }
      settings.mockRestore();
      expect(await refusalOver(RAW)).toBeUndefined();
   }, 60_000);
}

it("leave the package's metadata to answer while its extracts are still planned", async () => {
   const pkg = await under(IN_PLACE, lacking(RAW));
   const { plan } = (pkg as unknown as { mz: { plan: object } }).mz;
   Object.defineProperty(plan, "extractPlan", {
      get() {
         throw new BuildPlanRefreshingError("being planned");
      },
   });
   expect(() => pkg.getExtractPlan()).toThrow(BuildPlanRefreshingError);
   // The warning comes with the plan.
   expect(pkg.getPackageMetadata().name).toBe("pkg");
   expect(warnings(pkg)).toEqual([]);
}, 60_000);

it("leave an extract that differs from its live query refused, by a host's contract named while its database is away", async () => {
   const published = await publish(`##! experimental.parameters
source: raw_orders(who::string is 'open') is warehouse.table('main.raw') extend { where: status = who }
source: own(who::string is 'closed') is raw_orders extend { dimension: one is 1 }
#(extract) into="lake.orders_x"
query: orders_x is own -> { select: id }
`);
   const refusal = (pkg: Package) => pkg.getExtractPlan()[0].refusal;
   const found = refusal(published);
   expect(found?.message).toContain("not the same");

   const { connections } = environment()["malloyConfig"].malloyConfig;
   const lookup = connections.lookupConnection.bind(connections);
   const away = spyOn(connections, "lookupConnection").mockImplementation(
      async (name) => {
         if (name === "warehouse") throw new Error("connect ECONNREFUSED");
         return lookup(name);
      },
   );
   restores.push(() => away.mockRestore());
   const row = await versions().getVersion(...KEY);
   await environment().reloadVersionInputs(
      "pkg",
      row,
      await hosted(published.getInputContract()!),
   );
   const after = await loaded();
   expect(after).not.toBe(published);
   expect(refusal(after)).toEqual(found);
}, 60_000);

/** Stored definitions that read an extract, by how each is declared. */
const STORED_OVER = {
   "a stored view": `${IN_PLACE}
source: viewed is orders_x extend {
   #(materialize) name="main.by_id"
   view: by_id is { group_by: id; aggregate: total is gross.sum() }
}
`,
   "a stored query over a view that is an extract": `source: raw_orders is warehouse.table('main.raw') extend {
   #(extract) into="lake.orders_x"
   view: open_orders is { where: status = 'open'; select: id, gross is amount + tax }
}
#(materialize) name="main.stored"
query: stored is raw_orders -> open_orders
`,
   "a stored source over the target by its path": `${IN_PLACE}
#(materialize) name="main.stored"
source: stored is lake.table('orders_x') -> { group_by: id }
`,
};

for (const [form, text] of Object.entries(STORED_OVER)) {
   it(`are whole of ${form} over the extract, which is refused alone`, async () => {
      const refused = (pkg: Package) =>
         (pkg.getPackageMetadata().warnings ?? []).flatMap(
            ({ code, reason }) => (reason ? [[code, reason]] : []),
         );
      const only = [[expect.any(String), "extract_reader_stored"]];
      const said = await environment().dryRunInstall(
         "pkg",
         async (staging) =>
            void writePackageFiles(
               staging,
               { "m.malloy": text },
               { manifest: { name: "pkg", version: "1.0.0" } },
            ),
         { publish: { accepted: false }, describe: refused },
      );
      expect(said).toEqual(only);
      const pkg = await publish(text);
      expect(refused(pkg)).toEqual(only);
      const contract = pkg.getInputContract()!;
      expect(contract.inputs.map(({ handle }) => handle)).toEqual([RAW]);
      expect(JSON.stringify(contract.upstreamSchemas)).not.toContain(
         "extract target",
      );
      // A start finds what the publish made.
      expect(await stand.restart()).toBe(0);
      expect(refused(await loaded())).toEqual(only);
   }, 90_000);
}

it("are whole of a version that was accepted while its target was asked for, from its next start on", async () => {
   asksForTargets = true;
   const text = STORED_OVER["a stored view"];
   expect(
      await publish(text).then(
         () => "published",
         (error: Error) => error.message,
      ),
   ).toContain("load-check-incomplete");
   await versions().publish(
      "pkg",
      async (staging) =>
         void writePackageFiles(
            staging,
            { "m.malloy": text },
            { manifest: { name: "pkg", version: "1.0.0" } },
         ),
      { sourceLocation: "/spec/pkg", promotion: "on-publish", accepted: true },
   );
   const codes = async () =>
      ((await loaded()).getPackageMetadata().warnings ?? []).map(
         ({ code }) => code,
      );
   await stand.restart();
   await stand.held.tryNow(NAME);
   expect(await codes()).toContain("load-contract-absent");

   asksForTargets = false;
   await stand.restart();
   // What a server does next at its start.
   await stand.held.captureFound({
      workers: 1,
      timeoutMs: 60_000,
      ended: () => {},
   });
   const after = await codes();
   expect(after).toContain("materialize-view-not-built");
   expect(after).not.toContain("load-contract-absent");
   expect(after).not.toContain("upstream-types-unread");
}, 90_000);
