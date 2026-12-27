// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as path from "path";
import type {
   GivenConnection,
   GivenInput,
} from "../service/compile/saves/given_schemas";
import type { MadeSave } from "../service/compile/saves/make_saves";
import type { MissingInput } from "../service/compile/saves/model_keys";
import {
   makeWholeSaves,
   type WholeSaves,
} from "../service/compile/saves/whole_saves";
import { versionFolder } from "../service/start/version_folder";

/** Reads what the maker lacks from an empty DuckDB: the packages hold their rows. */
async function readOf(
   missing: MissingInput[],
   duckdb: DuckDBConnection,
   failed?: "refuse",
) {
   const connections: GivenConnection[] = [];
   const inputs: GivenInput[] = [];
   for (const input of missing) {
      if (input.kind === "connection") {
         connections.push({ name: input.connection, dialect: "duckdb" });
      } else if (input.kind === "sql") {
         const { structDef, error } = await duckdb.fetchSchemaForSQLStruct(
            {
               type: "sql_select",
               name: input.sql,
               selectStr: input.sql,
               connection: input.connection,
               dialect: "duckdb",
               fields: [],
            } as unknown as Parameters<
               DuckDBConnection["fetchSchemaForSQLStruct"]
            >[0],
            {},
         );
         if (!structDef) throw new Error(error);
         inputs.push({ ...input, schema: structDef });
      } else {
         // By the key that a compile asks with, which names the schema.
         const key = `${input.connection}:${input.name}`;
         const { schemas, errors } = await duckdb.fetchSchemaForTables(
            { [key]: input.name },
            {},
         );
         if (!schemas[key]) {
            if (failed === "refuse") continue;
            throw new Error(errors[key]);
         }
         inputs.push({ ...input, schema: schemas[key] });
      }
   }
   return { inputs, connections };
}

/** The saves of every model file of the package in `folder`, made in `directory`. */
export async function wholeSavesOf(
   folder: string,
   directory: string,
   duckdb: DuckDBConnection,
): Promise<WholeSaves> {
   const { paths, queriesLimited, materialization, scope } =
      await versionFolder(folder);
   return makeWholeSaves(
      {
         folder,
         directory,
         paths,
         inputs: [],
         connections: [{ name: "duckdb" }],
         queriesLimited,
         storedTables: {
            materialization,
            versionScoped: scope === "version",
            extractReaderStored: [],
         },
      },
      (missing) => readOf(missing, duckdb, "refuse"),
   );
}

/** What the maker makes of the model files `paths` of the package in `folder`. */
export async function savesOf(
   folder: string,
   paths: string[],
   duckdb: DuckDBConnection,
): Promise<MadeSave[]> {
   const directory = fs.mkdtempSync(path.join(folder, "..", "saves-"));
   try {
      const { made } = await makeWholeSaves(
         {
            folder,
            directory,
            paths,
            inputs: [],
            connections: [{ name: "duckdb" }],
            queriesLimited: true,
         },
         (missing) => readOf(missing, duckdb),
      );
      return made;
   } finally {
      fs.rmSync(directory, { recursive: true, force: true });
   }
}
