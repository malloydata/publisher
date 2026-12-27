// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   Environment,
   VersionHolder,
} from "../service/environment/environment";
import type { BindFrom } from "../service/materialization";
import type { Model } from "../service/package/model";
import { contractFor } from "./contract_fixture";
import { withModel } from "../service/package/load_package";
import type { Package } from "../service/package/package";

type Resolver = Parameters<Environment["setRunStoreBindingResolver"]>[0];

/** Binds a version again to what `read` answers, from now on what its store says. */
export function rebindTo(
   env: Environment,
   packageName: string,
   versionId: string,
   read: (reader: Parameters<Resolver>[1]) => ReturnType<Resolver>,
   options?: Parameters<Environment["rebindVersionFromStore"]>[2],
): Promise<boolean> {
   env.setRunStoreBindingResolver((_name, reader) => read(reader));
   return env.rebindVersionFromStore(packageName, versionId, options);
}

/**
 * The model at `modelPath`, in memory for as long as the process: a spec reads it
 * where the server reads one only inside {@link withModel}.
 */
export function heldModel(
   pkg: Package | undefined,
   modelPath: string,
): Promise<Model | undefined> {
   if (!pkg) return Promise.resolve(undefined);
   return new Promise((resolve, reject) => {
      withModel(pkg, modelPath, (model) => {
         resolve(model);
         return new Promise<never>(() => {});
      }).catch(reject);
   });
}

/** Each stand-in contract (`contractFor()`) as the columns that its DuckDB table has. */
async function withOwnColumns(
   pkg: Package,
   tables: RunTables["tables"],
): Promise<RunTables["tables"]> {
   const standIn = JSON.stringify(contractFor());
   const own: typeof tables = {};
   for (const [address, entry] of Object.entries(tables)) {
      own[address] = entry;
      if (JSON.stringify(entry.contract) !== standIn) continue;
      const connection = await pkg.getMalloyConnection(
         entry.connectionName ?? "duckdb",
      );
      const { rows } = await connection
         .runSQL(`DESCRIBE SELECT * FROM ${entry.tableName}`)
         .catch(() => ({ rows: [] }));
      const columns = rows.map((row) => ({
         name: String(row.column_name),
         type: String(row.column_type),
      }));
      if (columns.length === 0) continue;
      own[address] = { ...entry, contract: contractFor(columns) as never };
   }
   return own;
}

type RunTables = Extract<BindFrom, { from: "runs" }>;

/**
 * Binds `pkg` to `tables` alone, by address, as this server's runs do when they
 * end. Throws where the bind fails. `predicted`: the columns of tables that a spec did
 * not make, by address.
 */
export async function bindTables(
   pkg: Package,
   tables: RunTables["tables"],
   {
      extracts = {},
      ...columns
   }: Partial<Pick<RunTables, "extracts" | "predicted">> = {},
): Promise<void> {
   const { environmentOf } = await import("./holder_for_specs");
   const environment = environmentOf(pkg) as unknown as
      | {
           versionHolder: VersionHolder;
           getEnvironmentName(): string;
           rebindUnversioned(
              packageName: string,
              tables: RunTables,
           ): Promise<Error | undefined>;
        }
      | undefined;
   if (!environment) {
      throw new Error("The package has no environment that binds it.");
   }
   const [packageName, versionId] = [pkg.getPackageName(), pkg.getVersionId()];
   const from: RunTables = {
      from: "runs",
      tables: columns.predicted ? tables : await withOwnColumns(pkg, tables),
      extracts,
      ...columns,
   };
   const error =
      versionId === undefined
         ? await environment.rebindUnversioned(packageName, from)
         : await environment.versionHolder.rebind(
              {
                 environmentName: environment.getEnvironmentName(),
                 packageName,
                 versionId,
              },
              { tables: from },
           );
   if (error) throw error;
}

/** {@link bindTables}, and the package that answers from then on. */
export async function boundTo(
   pkg: Package,
   tables: RunTables["tables"],
): Promise<Package> {
   await bindTables(pkg, tables);
   const { environmentOf } = await import("./holder_for_specs");
   const environment = environmentOf(pkg) as unknown as Environment;
   return environment.peekPackage(pkg.getPackageName()) ?? pkg;
}
