// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version made as the load worker makes one, over one database, a DuckDB or a
 * Postgres: its saves, its version file, and the bind of its stored tables, with
 * no package loaded.
 */

import type { ModelDef } from "@malloydata/malloy";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { PostgresConnection } from "@malloydata/db-postgres";
import type { SQLSourceRequest } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import type {
   GivenConnection,
   GivenInput,
} from "../service/compile/saves/given_schemas";
import type { MissingInput } from "../service/compile/saves/model_keys";
import {
   type VersionFile,
   VersionFiles,
} from "../service/compile/saves/version_file";
import {
   makeWholeSaves,
   runSavesJob,
   type WholeSaves,
   writeVersionFile,
} from "../service/compile/saves/whole_saves";
import { registerExtractRerooter } from "../service/extracts/extract_rerooter";
import { NO_PEERS } from "../service/connections/connection_digest_peers";
import { planAtSettings } from "../service/materialization/plan/plan_at_settings";
import type { StoredTables } from "../service/materialization/plan/stored_tables";
import { VersionMaker } from "../service/compile/saves/version_maker";
import { VersionRecord } from "../service/compile/saves/version_record";
import { copyReportsIn } from "../service/compile/saves/copy_reports";
import { SaveStore } from "../service/compile/saves/save_store";
import type { WrittenJob } from "../service/compile/saves/written_saves";
import {
   type BindFrom,
   bindVersion,
   type BoundVersion,
   columnsForBind,
   type WrittenModel,
   writtenModelsOf,
} from "../service/materialization";
import { upstreamTableKey } from "../service/materialization/domain/upstream_schemas";
import { readUpstreamSchemas } from "../service/materialization/run/upstream_schema_read";
import type { contractKeyName } from "../service/materialization/domain/column_contract";
import {
   askStrings,
   stringQuestions,
} from "../service/materialization/serve/string_answers";
import { refreshStringCapabilities } from "../service/materialization/serve/source_capability";
import type { WrittenSaves } from "../service/materialization/domain/binding";
import { originOf } from "../service/materialization/domain/table_plans";
import { compileURL } from "../service/core/compile_root";
import { ModelPolicy } from "../service/model/model_policy";
import type { Model } from "../service/package/model";
import { contractFor } from "./contract_fixture";
import { modelFromFile } from "./model_from_file";

/** The one connection of a version. */
export type Database = DuckDBConnection | PostgresConnection;

const settingsOf = ({ database }: Pick<MadeVersion, "database">) => ({
   environmentName: "env",
   packageName: "pkg",
   digestShared: {},
   connection: () => ({
      identity: "identity",
      type: database.dialectName,
      managed: false,
   }),
});

/**
 * What `input` is on `database`, as the main thread reads it for the worker: a copy, for
 * the connection keeps the schema, and a later compile over it writes into that.
 */
async function readInput(
   database: Database,
   input: MissingInput,
): Promise<GivenInput> {
   if (input.kind === "connection") throw new Error("the dialects are given");
   if (input.kind === "table") {
      // Malloy names the schema by this key.
      const key = `${input.connection}:${input.name}`;
      const { schemas, errors } = await database.fetchSchemaForTables(
         { [key]: input.name },
         {},
      );
      if (!schemas[key]) throw new Error(errors[key]);
      const given = { ...input, schema: structuredClone(schemas[key]) };
      // A DuckDB table is stored without the types that its catalog names.
      if (database.dialectName === "duckdb") return given;
      const table = { connectionName: input.connection, table: input.name };
      const read = await readUpstreamSchemas({
         tables: [table],
         connection: async () => database,
         refresh: true,
      });
      return { ...given, types: read[upstreamTableKey(table)] };
   }
   const { structDef, error } = await database.fetchSchemaForSQLStruct(
      {
         type: "sql_select",
         name: input.sql,
         selectStr: input.sql,
         connection: input.connection,
         dialect: input.dialect,
         fields: [],
      } as unknown as SQLSourceRequest,
      {},
   );
   if (!structDef) return { ...input, schema: null, refused: error! };
   return { ...input, schema: structuredClone(structDef) };
}

interface MadeVersion {
   folder: string;
   /** The folder of the saves. */
   directory: string;
   saves: WholeSaves;
   version: VersionFile;
   storedTables: StoredTables;
   /** Its one connection. */
   database: Database;
}

/**
 * The version of `files` in `folder`, its saves in `directory`. `others`: connections
 * beside `database`, whose texts it answers too.
 */
export async function makeVersion(
   { folder, directory }: { folder: string; directory: string },
   files: Readonly<Record<string, string>>,
   database: Database,
   /** The package's own `materialization` block. */
   materialization: NonNullable<
      Parameters<typeof makeWholeSaves>[0]["storedTables"]
   >["materialization"] = null,
   others: readonly GivenConnection[] = [],
): Promise<MadeVersion> {
   for (const [name, text] of Object.entries(files)) {
      const file = path.join(folder, name);
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, text);
   }
   const saves = await makeWholeSaves(
      {
         folder,
         directory,
         paths: Object.keys(files).sort(),
         inputs: [],
         connections: [
            { name: database.name, dialect: database.dialectName },
            ...others,
         ],
         queriesLimited: false,
         storedTables: {
            materialization,
            versionScoped: false,
            extractReaderStored: [],
            version: {
               id: "1.0.0",
               files: { files: new Map(), refused: new Map() },
            },
         },
      },
      async (missing) => ({
         inputs: await Promise.all(missing.map((m) => readInput(database, m))),
         connections: [],
      }),
   );
   const versions = new VersionFiles(directory);
   const written = await writeVersionFile(versions, {
      ...saves,
      contentHash: "content",
   });
   if (!written) throw new Error(JSON.stringify(saves.made));
   const file = await versions.get(written.key);
   if (!file.found) throw new Error(file.reason);
   const { version } = file;
   const storedTables = version.storedTables;
   if (!storedTables || "failed" in storedTables) {
      throw new Error(storedTables?.failed ?? "nothing was planned");
   }
   return { folder, directory, saves, version, storedTables, database };
}

/** The address of each stored table of `made`, by the name its plan gives it. */
export function addressesOf(made: MadeVersion): Record<string, string> {
   const { plan } = planAtSettings(made.storedTables, settingsOf(made));
   return Object.fromEntries(
      Object.values(plan?.sources ?? {}).map(({ name, sourceEntityId }) => [
         name,
         sourceEntityId,
      ]),
   );
}

/** How the tables of a version are bound, each by the name of its source. */
interface BoundAs {
   /** Names the tables. */
   build?: string;
   /** What the manifest says of a table besides its name and columns. */
   entries?: Readonly<Record<string, Partial<BindFrom["tables"][string]>>>;
   /** The key checks that a table's build passed, as `contractKeyName` names them. */
   unique?: Readonly<
      Record<
         string,
         [level: Parameters<typeof contractKeyName>[0], name: string][]
      >
   >;
   /** The columns that a table's engine holds as a DOUBLE, whatever it was built with. */
   asDouble?: Readonly<Record<string, string[]>>;
   /** Tables of the connection that are copies which extracts of the package made. */
   extracts?: readonly string[];
   /** The manifest that names the tables cannot be read, and no row holds what it held. */
   manifestUnread?: boolean;
   /** Whether discovery lists only what each file exports. */
   curated?: boolean;
}

/** The bind of `made` over a manifest that names, for a source, a table of its connection. */
async function bindTables(
   made: MadeVersion,
   tables: Readonly<Record<string, string>>,
   { entries: said = {}, asDouble = {}, unique = {}, manifestUnread }: BoundAs,
): Promise<BoundVersion> {
   const { storedTables, database } = made;
   const addresses = addressesOf(made);
   const entries: BindFrom["tables"] = {};
   for (const [name, tableName] of Object.entries(tables)) {
      const described = `SELECT column_name AS name, data_type AS type FROM information_schema.columns WHERE table_name = '${tableName}' ORDER BY ordinal_position`;
      // Malloy's Postgres connection takes each row as one column of JSON.
      const { rows } = await database.runSQL(
         database.dialectName === "postgres"
            ? `SELECT row_to_json(c) AS row FROM (${described}) c`
            : described,
      );
      const columns = rows.map(({ name, type }) => ({
         name: String(name),
         type: String(type),
      }));
      entries[addresses[name]] = {
         tableName,
         connectionName: database.name,
         contract: {
            ...contractFor(columns),
            dialect: database.dialectName,
            keys: Object.fromEntries(
               (unique[name] ?? []).map(([level, key]) => [
                  key,
                  { level, unique: true, nullFree: true },
               ]),
            ),
         },
         ...said[name],
      };
   }
   return bindVersion({
      ...settingsOf(made),
      versionId: "1.0.0",
      storedTables,
      tables: manifestUnread
         ? null
         : {
              from: "manifest",
              location: "/manifests/one.json",
              digest: "d1",
              tables: entries,
              extracts: {},
           },
      digestShared: NO_PEERS,
      readColumns: async (some, sources) => {
         const read = await columnsForBind([some, sources], {
            connection: async () => database,
         });
         for (const [name, held] of Object.entries(asDouble)) {
            const of = read.get(addresses[name]);
            if (!of || !("columns" in of)) continue;
            for (const column of of.columns) {
               if (held.includes(column.name)) column.storedAsDouble = true;
            }
         }
         return read;
      },
      mode: "published",
   });
}

export interface ServedVersion {
   /** It is bound; its models are in `directory`. */
   record: VersionRecord;
   bound: BoundVersion;
   written: WrittenModel[];
   /** Those of `written` that a job made: none when all were saved. */
   jobs: WrittenModel[][];
   /** What is saved of `written`. */
   models: WrittenSaves;
   /**
    * The model file at `path`, answering from the tables through what is saved, or
    * with `compiling` as a version with no saves does.
    */
   model(path: string, how?: "compiling"): Promise<Model>;
   /** From now on the connection points to where the table of `source` is not. */
   lose(source: string): void;
}

const siblingsByVersion = new WeakMap<
   MadeVersion,
   Promise<Map<string, ModelDef>>
>();

/** What each file of `made` compiled to, by its URL: a model finds the others, as in a package. */
function siblingsOf(
   made: MadeVersion,
   connections: Map<string, Database>,
): Promise<Map<string, ModelDef>> {
   let found = siblingsByVersion.get(made);
   if (!found) {
      found = (async () => {
         const out = new Map<string, ModelDef>();
         for (const { path: modelPath } of made.version.files) {
            const model = await modelFromFile({
               packageName: "pkg",
               packagePath: made.folder,
               modelPath,
               connections,
               policy: ModelPolicy.fixed({}),
            });
            const def = model.getModelDef();
            if (def) out.set(compileURL(modelPath).href, def);
         }
         return out;
      })();
      siblingsByVersion.set(made, found);
   }
   return found;
}

/** `made`, with a table of what each query of `tables` gives bound in place of the source it names. */
export async function servedVersion(
   made: MadeVersion,
   tables: Readonly<Record<string, string>>,
   as: BoundAs = {},
): Promise<ServedVersion> {
   const { folder, directory, saves, version, storedTables, database } = made;
   const names: Record<string, string> = {};
   for (const [name, sql] of Object.entries(tables)) {
      names[name] = `${name}_${as.build ?? "build_1"}`;
      await database.runSQL(`DROP TABLE IF EXISTS ${names[name]}`);
      await database.runSQL(`CREATE TABLE ${names[name]} AS ${sql}`);
   }
   const bound = await bindTables(made, names, as);
   const files = version.files.filter(({ state }) => state === "saved");
   const written = writtenModelsOf(files, storedTables, bound);
   const jobs: WrittenModel[][] = [];
   const maker = new VersionMaker({
      makeSaves: async ({ job, read }) => {
         jobs.push((job as WrittenJob).written);
         // A copy, as a worker gets one.
         return runSavesJob(
            structuredClone(job),
            read as Parameters<typeof runSavesJob>[1],
         );
      },
   });
   const unsaved = await maker.write(
      { packageName: "pkg", directory },
      written,
      async () => ({
         folder,
         inputs: saves.inputs,
         connections: saves.connections,
         queriesLimited: false,
      }),
   );
   if (unsaved.length > 0) throw new Error(JSON.stringify(unsaved));

   const questions = stringQuestions(
      storedTables.strings ?? [],
      bound.boundSources,
      () => "identity",
   );
   const store = new SaveStore(directory);
   const record = new VersionRecord();
   record.compile({ key: "key", version });
   record.bind({
      tables: bound.snapshot.entries,
      written,
      reports: await copyReportsIn(store, written),
      bound,
      strings: {
         questions,
         answers: await askStrings(questions, database, {
            signal: AbortSignal.timeout(60_000),
         }),
      },
   });
   const models = record.current.writtenSaves(async (key) => {
      const read = await store.get(key);
      return read.found ? (read.value as object) : undefined;
   });
   const plan = bound.plan!;
   const planned = new Map(
      Object.entries(plan.plan?.sources ?? {}).map(([sourceID, source]) => [
         sourceID,
         {
            sourceID,
            name: source.name!,
            sourceEntityId: source.sourceEntityId!,
            origin: originOf(source.origin),
            columns: source.columns as { name: string; type: string }[],
         },
      ]),
   );
   const config = new Map([[database.name, database]]);
   if (as.extracts) {
      registerExtractRerooter(config, {
         queryTargets: () =>
            as.extracts!.map((table) => ({
               declaredBy: { target: `${database.name}.${table}` },
               connection: database.name,
               table,
               kind: "source",
            })),
         viewTargets: () => [],
         isTargetTable: () => false,
         rerootedText: async (_path: string, text: string) => text,
      } as unknown as Parameters<typeof registerExtractRerooter>[1]);
   }
   const lost = new Set<string>();
   const siblings = await siblingsOf(made, config);
   return {
      record,
      bound,
      written,
      jobs,
      models,
      model: async (modelPath, how) => {
         const snapshot = {
            ...bound.snapshot,
            lost: (address: string) => lost.has(address),
            ...(how ? {} : { models }),
         };
         const model = await modelFromFile({
            packageName: "pkg",
            packagePath: folder,
            modelPath,
            connections: config,
            policy: ModelPolicy.fixed({
               discoveryCuration: as.curated,
               snapshot: () => snapshot,
               materializedTables: { planned, bound: snapshot.entries },
               siblingModelDefResolver: (url) => siblings.get(url),
            }),
         });
         model.setServedCopyContext(folder, config, plan.materializePlans);
         model.setStringCapabilityReader(refreshStringCapabilities);
         await model.refreshStringCapabilities();
         return model;
      },
      lose: (source) => void lost.add(addressesOf(made)[source]!),
   };
}
