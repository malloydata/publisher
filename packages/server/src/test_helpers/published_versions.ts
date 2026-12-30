// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Packages in folders of their own, each both as a load and a run plan it (over its
 * connections, on this thread) and as the load worker saves it: its saves, and the
 * version's file with the facts of its stored tables.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   FixedConnectionMap,
   type LookupConnection,
   MalloyConfig,
   type SQLSourceRequest,
} from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { TYPE_CONFIG_FIELD } from "../service/address/connection_classes";
import { UnknownConnectionKeys } from "../service/address/stored_identity";
import type { GivenInput } from "../service/compile/saves/given_schemas";
import type { MissingInput } from "../service/compile/saves/model_keys";
import type { StoredTablesJob } from "../service/compile/saves/stored_tables_job";
import { VersionFiles } from "../service/compile/saves/version_file";
import {
   makeWholeSaves,
   runSavesJob,
   savesAnswerOf,
   type SavesJob,
   writeVersionFile,
} from "../service/compile/saves/whole_saves";
import {
   recordConnectionType,
   resolveConnectionTypes,
   resolveManagedConnections,
} from "../service/connections/connection_type";
import { savedTargetPath } from "../service/core/saved_target";
import {
   ExtractBinder,
   extractAddressesOf,
} from "../service/extracts/extract_binding";
import { registerExtractRerooter } from "../service/extracts/extract_rerooter";
import type { BuildPlanPackage } from "../service/materialization/domain/plan_input";
import { upstreamTableKey } from "../service/materialization/domain/upstream_schemas";
import type { Settings } from "../service/materialization/plan/plan_at_settings";
import { readUpstreamSchemas } from "../service/materialization/run/upstream_schema_read";
import {
   connectionStoredIdentity,
   storedAddressPortOf,
} from "../service/package/stored_address_port";
import { hashPackageTreeWithFiles } from "../service/versions/package_content_hash";
import {
   DialectConnection,
   nativeTypesOf,
   type StoredDialect,
   WAREHOUSES,
} from "./dialect_connection";
import { tempBuildPlanPackages } from "./incremental_test_harness";
import type { managedLake } from "./managed_lake";
import { malloyFilesOf } from "./repository_packages";

export const unknownKeys = new UnknownConnectionKeys(() => {});
export const NAMES = { environmentName: "env", packageName: "pkg" };

/** A package that {@link publishedVersions} opened. */
export interface OpenedVersion {
   pkg: BuildPlanPackage;
   folder: string;
   duckdb: DuckDBConnection;
   connections: Map<string, DuckDBConnection>;
   dialect: StoredDialect | undefined;
   files: Awaited<ReturnType<typeof hashPackageTreeWithFiles>>["files"];
   /** What binds the targets of its extracts, and the connections that answer for them. */
   extracts?: { binder: ExtractBinder; bound: LookupConnection<Connection> };
}

type ExtractsOf = Awaited<ReturnType<typeof managedLake>>["extracts"];

/** Call `cleanup` after each test. */
export function publishedVersions() {
   const packages = tempBuildPlanPackages();
   const cleanups: (() => unknown)[] = [];
   const cleanup = async () => {
      for (const one of cleanups.splice(0)) await one();
      await packages.cleanup();
   };

   /**
    * The package of `models`, with every other file of `from`, on an empty DuckDB.
    * `dialect`: on `wh` too, which compiles as it and is asked for nothing.
    * `on`: on these instead, which the caller closes. `lake`: where its extracts go.
    */
   async function open(
      models: Record<string, string>,
      {
         from,
         dialect,
         on,
         lake,
      }: {
         from?: string;
         dialect?: StoredDialect;
         on?: ReadonlyMap<string, DuckDBConnection>;
         lake?: ExtractsOf;
      } = {},
   ) {
      const pkg = await packages.create(models);
      const folder = pkg.getPackagePath();
      if (from) fs.cpSync(from, folder, { recursive: true, force: false });
      const connections = new Map(
         on ?? [
            [
               "duckdb",
               recordConnectionType(
                  new DuckDBConnection("duckdb", ":memory:", folder),
                  "duckdb",
               ),
            ],
         ],
      );
      const duckdb = connections.get("duckdb")!;
      if (dialect) {
         const { type, at } = WAREHOUSES[dialect];
         const settings = at ? { [at]: "one" } : {};
         connections.set(
            "wh",
            recordConnectionType(new DialectConnection(dialect, folder), type, {
               config: {
                  name: "wh",
                  type,
                  [TYPE_CONFIG_FIELD[type]]: settings,
               },
            }),
         );
      }
      for (const [name, one] of connections) {
         if (!on?.has(name)) cleanups.push(() => one.close());
      }
      const { files } = await hashPackageTreeWithFiles(folder);
      const extracts = lake && (await extractsIn(folder, connections, lake));
      return { pkg, folder, duckdb, connections, dialect, files, extracts };
   }

   async function extractsIn(
      packagePath: string,
      connections: ReadonlyMap<string, DuckDBConnection>,
      lake: ExtractsOf,
   ) {
      const { packageName, environmentName } = NAMES;
      const binder = new ExtractBinder(
         { packageName, packagePath },
         { environmentName, ...lake },
         async (name) => connections.get(name!) as Connection,
      );
      return { binder, bound: binder.connectionsFor(await binder.scan()) };
   }

   const typesRead = async (
      { connections, dialect }: OpenedVersion,
      tables: Parameters<typeof readUpstreamSchemas>[0]["tables"],
   ): ReturnType<typeof readUpstreamSchemas> => {
      if (dialect) {
         const columns = Object.entries(nativeTypesOf(dialect)).map(
            ([name, nativeType]) => ({ name, nativeType }),
         );
         return Object.fromEntries(
            tables.map((table) => [
               upstreamTableKey(table),
               { columns, dialect },
            ]),
         );
      }
      return readUpstreamSchemas({
         tables,
         connection: async (name) => connections.get(name) as never,
         refresh: true,
      });
   };

   /** The published version, as a load and a run plan it. */
   function publishedOf(opened: OpenedVersion): BuildPlanPackage {
      const { pkg, folder, connections, files, extracts } = opened;
      const map = new FixedConnectionMap(connections, "duckdb");
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => extracts?.bound ?? map);
      if (extracts) registerExtractRerooter(config, extracts.binder);
      return {
         ...pkg,
         getMalloyConfig: () => config,
         getMalloyConnection: async (name) => connections.get(name) as never,
         extractReaderStored: async () =>
            (await extracts?.binder.readerStored()) ?? [],
         getVersionId: () => "1.0.0",
         readUpstreamSchemas: (tables) => typesRead(opened, tables),
         storedAddressPort: async () =>
            storedAddressPortOf({
               packagePath: folder,
               ...NAMES,
               versionId: "1.0.0",
               files,
               unknownKeys,
            }),
      };
   }

   /**
    * The version's file, as read back from disk. `buildModels`: what the load worker
    * makes for a run from the version's saves.
    */
   async function versionFileOf(
      opened: OpenedVersion,
      {
         withTypes = true,
         ...changes
      }: Partial<StoredTablesJob> & { withTypes?: boolean } = {},
   ) {
      const { folder, connections, files, extracts } = opened;
      const binder = extracts?.binder;
      const directory = fs.mkdtempSync(path.join(folder, "..", "saves-"));
      cleanups.push(() =>
         fs.rmSync(directory, { recursive: true, force: true }),
      );
      const read = async (missing: MissingInput[]) => {
         const inputs: GivenInput[] = [];
         for (const input of missing) {
            const connection = connections.get(input.connection)!;
            const bound =
               input.kind === "table"
                  ? await extracts?.bound.lookupConnection(input.connection)
                  : undefined;
            if (
               input.kind === "table" &&
               extractAddressesOf(bound)?.has(input.name.toLowerCase())
            ) {
               const { schemas, errors } = await bound!.fetchSchemaForTables(
                  { table: input.name },
                  {},
               );
               if (!schemas.table) throw new Error(errors.table);
               // As a capture gives it: by the name that every save uses.
               const tablePath = savedTargetPath(input.name);
               const schema = { ...schemas.table, tablePath };
               inputs.push({ ...input, schema });
            } else if (input.kind === "sql") {
               const { structDef, error } =
                  await connection.fetchSchemaForSQLStruct(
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
               if (!structDef) throw new Error(error);
               inputs.push({ ...input, schema: structDef });
            } else if (input.kind === "table") {
               const { schemas, errors } = await (
                  bound ?? connection
               ).fetchSchemaForTables({ table: input.name }, {});
               if (!schemas.table) throw new Error(errors.table);
               const table = {
                  connectionName: input.connection,
                  table: schemas.table.tablePath,
               };
               const types = (await typesRead(opened, [table]))[
                  upstreamTableKey(table)
               ];
               inputs.push({
                  ...input,
                  schema: schemas.table,
                  ...(withTypes && types && { types }),
               });
            }
         }
         return { inputs, connections: [] };
      };
      const job: SavesJob = {
         folder,
         directory,
         paths: malloyFilesOf(folder),
         inputs: [],
         connections: [...connections].map(([name, { dialectName }]) => ({
            name,
            dialect: dialectName,
         })),
         queriesLimited: false,
         storedTables: {
            materialization: null,
            versionScoped: false,
            extractReaderStored: (await binder?.readerStored()) ?? [],
            version: { id: "1.0.0", files },
            ...changes,
         },
         ...(binder && {
            extracts: {
               bound: await binder.boundFiles(),
               queries: await binder.ownQueries(),
               rewrites: [...(await binder.rerootedTexts())].map(
                  ([modelPath, source]) => ({ modelPath, source }),
               ),
               views: await binder.viewsReRooted(),
            },
         }),
      };
      const saves = await makeWholeSaves(job, read);
      const versions = new VersionFiles(directory);
      const written = await writeVersionFile(versions, {
         ...saves,
         contentHash: "content",
      });
      const file = await versions.get(written!.key);
      if (!file.found) throw new Error(file.reason);
      const tables = file.version.storedTables!;
      if ("failed" in tables) throw new Error(tables.failed);
      const failed = saves.made.flatMap((one) =>
         one.state === "failed" ? one.failed.message : [],
      );
      const buildModels = async (changed: Partial<SavesJob> = {}) => {
         const { inputs, connections } = saves;
         // Copies, as they cross to the worker and back.
         const asked = structuredClone({
            ...job,
            inputs,
            connections,
            plansOnly: true,
            buildModels: true,
            ...changed,
         });
         const answer = await runSavesJob(asked, async (missing) => {
            throw new Error(`asked for ${JSON.stringify(missing)}`);
         });
         return savesAnswerOf(structuredClone(answer)).buildModels!;
      };
      return {
         tables,
         failed,
         saves,
         buildModels,
         ...written!,
      };
   }

   return { open, publishedOf, versionFileOf, typesRead, cleanup };
}

/** Which of `connections` have one digest, as the server tells them apart. */
function digestPeers(
   connections: ReadonlyMap<string, DuckDBConnection>,
): Settings["digestShared"] {
   const digests = [...connections.values()].map((one) => one.getDigest());
   return {
      shared: (name) => {
         const digest = connections.get(name)?.getDigest();
         const peers = digests.filter((one) => one === digest);
         return peers.length > 1 ? digest : undefined;
      },
   };
}

/** The settings of this moment, as `opened` has its connections. */
export function settingsOf({ connections }: OpenedVersion): Settings {
   const types = resolveConnectionTypes(connections);
   const managed = resolveManagedConnections(connections);
   return {
      ...NAMES,
      digestShared: digestPeers(connections),
      connection: (name) => {
         const connection = connections.get(name);
         return (
            connection && {
               identity: connectionStoredIdentity(
                  name,
                  connection,
                  unknownKeys,
               ),
               type: types[name]!,
               managed: managed.includes(name),
            }
         );
      },
   };
}

/** The model files of the package in `dir`. */
export const modelsIn = (dir: string, edit = (text: string) => text) =>
   Object.fromEntries(
      // Builds of two connections or files stand in the files' order.
      malloyFilesOf(dir)
         .sort()
         .map((file) => [
            file,
            edit(fs.readFileSync(path.join(dir, file), "utf8")),
         ]),
   );

/** `text` with every source, query and view of it declared stored. */
export const allStored = (text: string) =>
   text
      .replace(/^(source|query): /gm, "#(materialize)\n$1: ")
      .replace(/^( +)(view: )/gm, "$1#(materialize)\n$1$2");
