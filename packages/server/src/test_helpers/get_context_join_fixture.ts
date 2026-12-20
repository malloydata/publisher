// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package compiled by the real Malloy compiler whose joins exercise what
 * get_context's join handling has to get right: one source reachable from two
 * roots, a source joined twice under different names (role-playing), and a
 * chain three joins deep. The SourceInfos and the ModelDef come from the
 * compiler, not from hand-written stand-ins, so a test built on it checks the
 * IR the server actually reads.
 *
 * Join graph (arrow = join, written alias):
 *
 *    ord --buyer--> cust --origin--> country
 *    ord --seller-> cust
 *    ord --region_r--> reg --c--> cust
 *    inv --customer--> cust
 *
 * From ord, `country_code` is reached as buyer.origin, seller.origin and
 * region_r.c.origin, the last one three joins deep.
 */

import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   isSourceDef,
   modelDefToModelInfo,
   Runtime,
   type Connection,
   type ModelDef,
   type SQLSourceDef,
   type SQLSourceRequest,
} from "@malloydata/malloy";
import { dbmetaAnnotations } from "@malloydata/malloy/connection";
import { AUTHORIZE_ROUTE } from "../service/governance/authorize_routes";
import { gateExprsForRoute } from "../service/governance/gate_registry_walk";
import {
   extractQueriesFromModelDef,
   type ExtractedQuery,
} from "../service/model/source_extraction";

export const JOIN_FIXTURE_MODEL_PATH = "m.malloy";

// An absolute file URL on every platform: a drive-less file:/// URL has no
// path on Windows, so getPackagePath's fileURLToPath would throw there.
const ROOT = `${pathToFileURL(path.resolve("/join-fixture")).href}/`;

const MODEL_TEXT = `
source: country is duckdb.sql("select 1 as id, 'US' as code") extend {
  #(doc) ISO code of the country.
  dimension: country_code is code
}

source: cust is duckdb.sql("select 1 as id, 1 as country_id, 'a' as nm") extend {
  #(doc) Name of the customer.
  dimension: name is nm
  #(doc) Number of customers.
  measure: customer_count is count()
  join_one: origin is country on origin.id = country_id
}

source: reg is duckdb.sql("select 1 as id, 1 as cust_id, 'r' as rn") extend {
  #(doc) Sales region.
  dimension: region is rn
  join_many: c is cust on c.id = cust_id
}

source: ord is duckdb.sql("select 1 as id, 1 as buyer_id, 1 as seller_id, 1 as reg_id, 's' as st") extend {
  #(doc) Order status.
  dimension: status is st
  #(doc) Total revenue.
  measure: revenue is count()
  join_one: buyer is cust on buyer.id = buyer_id
  join_one: seller is cust on seller.id = seller_id
  join_one: region_r is reg on region_r.id = reg_id
}

source: inv is duckdb.sql("select 1 as id, 1 as cust_id, 'i' as rf") extend {
  #(doc) Invoice reference.
  dimension: ref is rf
  join_one: customer is cust on customer.id = cust_id
}
`;

export interface DbmetaStub {
   table?: string;
   columns?: Record<string, string>;
}

/**
 * A DuckDB connection that annotates each `duckdb.sql` schema the way a
 * BigQuery connection with `dbmeta` on does, keyed by the SQL text.
 */
class DescribedDuckDBConnection extends DuckDBConnection {
   constructor(private readonly dbmeta: Record<string, DbmetaStub>) {
      super("duckdb", ":memory:");
   }

   override async fetchSelectSchema(
      request: SQLSourceRequest,
   ): Promise<SQLSourceDef | string> {
      const def = await super.fetchSelectSchema(request);
      const stub = this.dbmeta[request.selectStr];
      if (typeof def === "string" || !stub) return def;
      return {
         ...def,
         ...dbmetaAnnotations({ description: stub.table }),
         fields: describeFields(def.fields, stub.columns ?? {}, ""),
      };
   }
}

/**
 * Annotate each column with its description, and each member of a record
 * column (a STRUCT, or an array of them) by its dotted path (`delivery.city`),
 * as BigQuery does for the fields nested in a RECORD.
 */
function describeFields<F extends { name: string }>(
   fields: F[],
   columns: Record<string, string>,
   prefix: string,
): F[] {
   return fields.map((field) => {
      const path = `${prefix}${field.name}`;
      const nested = (field as { fields?: Array<{ name: string }> }).fields;
      return {
         ...field,
         ...dbmetaAnnotations({ description: columns[path] }),
         ...(nested
            ? { fields: describeFields(nested, columns, `${path}.`) }
            : {}),
      };
   });
}

/** Compile the fixture and return a Package-shaped stand-in over it. */
export async function compileJoinFixture(
   modelPath: string = JOIN_FIXTURE_MODEL_PATH,
   options: {
      /** Replaces the fixture's model text. */
      modelText?: string;
      /** What `model.getSources()` reports: the compiled sources' gates. */
      apiSources?: Array<{ name: string; authorize?: string[] }>;
      /**
       * Sources the model compiles but does not list, as a package that exports
       * only some of its sources does: they stay joinable and never reach the
       * index.
       */
      hiddenSources?: string[];
      /**
       * Database descriptions for `duckdb.sql` sources, by their SQL text;
       * a record member's column is named by its dotted path.
       */
      dbmeta?: Record<string, DbmetaStub>;
   } = {},
): Promise<{ pkg: unknown; modelDef: ModelDef }> {
   const duckdb = options.dbmeta
      ? new DescribedDuckDBConnection(options.dbmeta)
      : new DuckDBConnection("duckdb", ":memory:");
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[`${ROOT}${modelPath}`, options.modelText ?? MODEL_TEXT]]),
      ),
      connections: new FixedConnectionMap(
         new Map<string, Connection>([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const compiled = await runtime
      .loadModel(new URL(`${ROOT}${modelPath}`), {
         importBaseURL: new URL(ROOT),
      })
      .getModel();
   const modelDef = (compiled as unknown as { _modelDef: ModelDef })._modelDef;
   const sourceInfos = modelDefToModelInfo(modelDef).entries.filter(
      (entry) =>
         entry.kind === "source" &&
         !(options.hiddenSources ?? []).includes(entry.name),
   );
   const model = {
      getSourceInfos: () => sourceInfos,
      getQueries: () => [],
      getModelDef: () => modelDef,
      ...(options.apiSources ? { getSources: () => options.apiSources } : {}),
   };
   await duckdb.close();
   return {
      pkg: {
         defaultSkills: () => ({ skills: [], overrides: [] }),
         listModels: async () => [{ path: modelPath }],
         getModel: (path: string) => (path === modelPath ? model : undefined),
      },
      modelDef,
   };
}

/**
 * Compile several model files with the real compiler and return a
 * Package-shaped stand-in that serves all of them. For a test that needs the
 * same source name defined in two files, or a join the single fixture does
 * not have.
 */
export async function compileModelFiles(
   files: Record<string, string>,
): Promise<{ pkg: unknown; modelDefs: Record<string, ModelDef> }> {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map(
            Object.entries(files).map(([path, text]) => [
               `${ROOT}${path}`,
               text,
            ]),
         ),
      ),
      connections: new FixedConnectionMap(
         new Map<string, Connection>([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   const models = new Map<
      string,
      {
         getSourceInfos: () => unknown[];
         getSources?: (
            includeHidden?: boolean,
         ) => Array<{ name: string; authorize: string[] }>;
         getQueries: () => ExtractedQuery[];
         getModelDef: () => ModelDef;
         getCompiledSourceText: () => string;
      }
   >();
   const modelDefs: Record<string, ModelDef> = {};
   for (const path of Object.keys(files)) {
      const compiled = await runtime
         .loadModel(new URL(`${ROOT}${path}`), {
            importBaseURL: new URL(ROOT),
         })
         .getModel();
      const modelDef = (compiled as unknown as { _modelDef: ModelDef })
         ._modelDef;
      const sourceInfos = modelDefToModelInfo(modelDef).entries.filter(
         (entry) => entry.kind === "source",
      );
      modelDefs[path] = modelDef;
      // Each source's `#(authorize)` expressions, read as the server reads
      // them, so a deny-all source is dropped as it is when served. Like the
      // server's `getSources`, the exported ones by default and every source
      // with `includeHidden`. Only a file with a gate gets `getSources`:
      // without it the index treats the model's givens as unknown and checks
      // none, which the other specs rely on.
      const allSources = Object.entries(modelDef.contents).flatMap(
         ([name, def]) =>
            isSourceDef(def)
               ? [
                    {
                       name,
                       authorize: [
                          ...new Set(
                             gateExprsForRoute(
                                def,
                                modelDef,
                                AUTHORIZE_ROUTE,
                             ).flat(),
                          ),
                       ],
                    },
                 ]
               : [],
      );
      const exported = new Set(sourceInfos.map((info) => info.name));
      const sources = allSources.filter((source) => exported.has(source.name));
      models.set(path, {
         getSourceInfos: () => sourceInfos,
         ...(allSources.some((source) => source.authorize.length > 0)
            ? {
                 getSources: (includeHidden = false) =>
                    includeHidden ? allSources : sources,
              }
            : {}),
         getQueries: () => extractQueriesFromModelDef(modelDef).queries,
         getModelDef: () => modelDef,
         getCompiledSourceText: () => files[path]!,
      });
   }
   await duckdb.close();
   return {
      pkg: {
         getPackagePath: () => fileURLToPath(ROOT),
         defaultSkills: () => ({ skills: [], overrides: [] }),
         listModels: async () => Object.keys(files).map((path) => ({ path })),
         getModel: (path: string) => models.get(path),
      },
      modelDefs,
   };
}

/** An EnvironmentStore stand-in that serves one package. */
export function storeServing(
   pkg: unknown,
   extra: Record<string, unknown> = {},
): never {
   return {
      getEnvironment: async () => ({
         getPackage: async () => pkg,
         getStaleCompileErrors: () => new Map(),
         listApiConnections: () => [],
      }),
      ...extra,
   } as never;
}
