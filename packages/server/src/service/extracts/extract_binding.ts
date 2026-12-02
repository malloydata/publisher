// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extracts, bound at load: its readers compile to its own
 * physical tables, so never-live is a property of the compiled model, not of
 * each place a query might decline.
 *
 * A package that declares `#(extract) into="credible.orders"` reads
 * `credible` through its own connection object, an {@link
 * ExtractBoundConnection}, never the environment's:
 *
 * - `credible.table('orders')` (any spelling of the managed catalog's
 *   `main.orders`) compiles to the extract's table in the storage destination
 *   over the same catalog, `<destination>.<schema>.<physical>`: the built
 *   table's columns once it exists, a prediction before
 *   (extract_columns.ts). A declared target never resolves to `main`.
 * - every other `credible` table moves to the destination's name for it, as
 *   the served copy's same-catalog move does (`destinationTablePath`), held
 *   to the managed connection's own scope;
 * - `.sql()` on it is refused, and a `sql_*` expression is refused at load
 *   (duckdb_lockdown.ts reads {@link extractScopeOf}).
 *
 * Its SQL runs on the destination's session, which reads the whole catalog,
 * so it is the security boundary between packages, and each statement it
 * runs is checked first: every table named in full, in a schema the managed
 * connection may read (each a base table made only of files its storage
 * scope reaches, same_catalog_tables.ts) or one of this package's own
 * extract tables, never a declared target's name in `main`. An extract table
 * it reads must exist (`EXTRACT_NOT_BUILT`), not have been refused at load
 * (`EXTRACT_REFUSED`), and be younger than its `freshness.max=`
 * (`EXTRACT_EXPIRED`); none of these is ever answered from anywhere else.
 *
 * Each statement looks the destination up again, so the destination's
 * session pool spreads statements over its members and a destination
 * rebuild's new generation serves the next one. The object is real, not a
 * proxy, and carries the managed connection's identity
 * (`recordExtractBoundConnection`), so every check keyed on a connection's
 * identity holds inside a declaring package. It has its own digest, naming
 * the package and its binding, so the load worker's schema cache never hands
 * one package's answer to another, or a binding's answer to the next.
 *
 * The targets are read from disk ({@link ExtractBinder.scan}) at every
 * compile the load pool runs, a what-if's text included, never once per
 * package, so an edit's targets are the ones its compile binds.
 */

import {
   Runtime,
   type Connection,
   type FetchSchemaOptions,
   type LookupConnection,
   type MalloyConfig,
   type MalloyQueryData,
   type PersistSQLResults,
   type PooledConnection,
   type QueryRecord,
   type QueryRunStats,
   type RunSQLOptions,
   type SQLSourceDef,
   type StreamingConnection,
   type TableSourceDef,
} from "@malloydata/malloy";
import { AsyncLocalStorage } from "async_hooks";
import { createHash } from "crypto";
import { logger } from "../../logger";
import type { components } from "../../api";
import {
   BadRequestError,
   ExtractUnavailableError,
   type ExtractUnavailableReason,
} from "../../errors";
import {
   connectionConfigOf,
   isManagedConnection,
   managedSchemasOf,
   MAIN_ONLY,
   recordExtractBoundConnection,
   type BoundCatalogScope,
} from "../connection_type";
import { runInternalSQL } from "../duckdb_lockdown";
import {
   type BoundReads,
   boundCatalogReads,
   managedCatalogMessage,
   managedTablePathRefusal,
} from "../managed_catalog_scope";
import { destinationTablePath } from "../materialization/domain/destination_table_path";
import { freshnessWindowSeconds } from "../materialization/domain/freshness";
import { isSameCatalog } from "../materialization/domain/same_catalog_build";
import { destinationSchemaOf } from "../materialization/domain/storage_table_path";
import { managedTablesReadableOn } from "../same_catalog_tables";
import {
   malloyTypePredictor,
   type CompiledExtractQuery,
   type ExtractColumn,
   type ExtractColumnPredictor,
} from "./extract_columns";
import { connectionIdentityOf } from "./extract_connection_identity";
import { extractPhysicalName } from "./extract_name";
import {
   formatExtractFindings,
   scanExtracts,
   type ExtractDeclaration,
   type ExtractScan,
} from "./extract_scan";

type ApiConnection = components["schemas"]["Connection"];

/** What a package's binding reads of its environment, each call live. */
export interface ExtractEnvironment {
   environmentName: string;
   /** The storage destinations, with their configs. */
   destinations(): readonly ApiConnection[];
   /** The current generation of destination connections. */
   destinationConfig(): MalloyConfig;
   /** The environment's root, which an identity names local paths relative to. */
   root?: string;
}

/** The package a binder binds. */
export interface ExtractPackage {
   packageName: string;
   packagePath: string;
}

/** A declaration that cannot be bound fails the load, with every finding. */
export class ExtractDeclarationError extends BadRequestError {
   constructor(findings: Parameters<typeof formatExtractFindings>[0]) {
      super(
         `The package's #(extract) declarations cannot be bound:\n${formatExtractFindings(findings)}`,
      );
   }
}

/** One target as a binding resolves it. */
interface BoundTarget {
   declaration: ExtractDeclaration;
   /**
    * Why it has no address: a connection it reads did not resolve, or has
    * no dataset identity (extract_connection_identity.ts). Its readers fail
    * to compile with this, rather than bind to a name that could move.
    */
   unaddressable?: string;
   /** The physical table, lower case. */
   physical: string;
   /** `<destination>.<schema>.<physical>`. */
   qualified: string;
}

/** The destination a managed connection's extracts are built in. */
interface ExtractDestination {
   name: string;
   schema: string;
}

/**
 * The destination over the same catalog as managed connection `name`
 * (`isSameCatalog`): one of that name first, else the first by name.
 */
function destinationFor(
   name: string,
   managed: ApiConnection | undefined,
   destinations: readonly ApiConnection[],
): ExtractDestination | undefined {
   const same = destinations
      .filter((d) => !!d.name && isSameCatalog(managed, d))
      .sort((a, b) =>
         a.name === name
            ? -1
            : b.name === name
              ? 1
              : (a.name ?? "") < (b.name ?? "")
                ? -1
                : 1,
      );
   const chosen = same[0];
   return chosen?.name
      ? { name: chosen.name, schema: destinationSchemaOf(chosen) }
      : undefined;
}

/** The extract tables whose predictions the current compile is inside. */
const predictingNow = new AsyncLocalStorage<ReadonlySet<string>>();

/**
 * The parts a `.table()` path must name on a connection of `type`, and the
 * name of those it may leave out otherwise: a default schema, project or
 * database resolves through the session, which an extract's name does not
 * cover.
 */
function partsRequired(type: string | undefined): {
   parts: number;
   part: string;
   prefixes: string[];
} {
   switch (type) {
      case "bigquery":
         return {
            parts: 3,
            part: "project",
            prefixes: ["<project>", "<dataset>"],
         };
      case "snowflake":
         return {
            parts: 3,
            part: "database and schema",
            prefixes: ["<database>", "<schema>"],
         };
      default:
         return { parts: 2, part: "schema", prefixes: ["<schema>"] };
   }
}

/**
 * Why `queryName`'s `<connection>.table('<path>')` does not name its table in
 * full for its connection's dialect, or undefined when it does. A file (a
 * path or URL) names itself.
 */
function unqualifiedRead(
   queryName: string,
   connection: string,
   path: string | undefined,
   type: string | undefined,
): string | undefined {
   // A file names itself only in full: a URL, or an absolute path. A relative
   // one resolves through the session's working directory and search path,
   // which an extract's name does not cover.
   if (path !== undefined && /^[a-z][a-z0-9+.-]*:\/\//i.test(path)) {
      return undefined;
   }
   if (path !== undefined && /^(?:\/|[A-Za-z]:[\\/])/.test(path)) {
      return undefined;
   }
   if (
      path !== undefined &&
      (/[/\\*]/.test(path) ||
         /\.(?:csv|tsv|parquet|json|jsonl|ndjson|xlsx|txt|gz|zst)$/i.test(path))
   ) {
      return `extract-table-unqualified: ${queryName} reads ${path} on ${connection} without naming its absolute path: an extract's table name hashes the dataset ${connection} reaches, never a default schema or search path, so name the table in full, as ${connection}.table('<absolute path or URL of ${path}>')`;
   }
   const { parts, part, prefixes } = partsRequired(type);
   const named = path?.split(".") ?? [];
   if (path !== undefined && named.length >= parts) return undefined;
   const shown = path ?? "<table>";
   const qualified = [
      ...prefixes.slice(0, Math.max(0, parts - Math.max(1, named.length))),
      shown,
   ].join(".");
   return `extract-table-unqualified: ${queryName} reads ${shown} on ${connection} without naming its ${part}: an extract's table name hashes the dataset ${connection} reaches, never a default schema or search path, so name the table in full, as ${connection}.table('${qualified}')`;
}

/** A SQL string literal. */
const literal = (value: string) => `'${value.replace(/'/g, "''")}'`;

/** What the catalog says of an extract table now. */
interface ExtractTableFacts {
   exists: boolean;
   baseTable: boolean;
   /** Its comment, which its build stamps with when it was built. */
   comment?: string;
}

/**
 * What a host's manifest entry for an extract's table says of it: the
 * fields a control plane writes on the entry it binds (`ManifestEntry`), read
 * when present. Absent, the table's own comment and the catalog answer.
 */
export interface ExtractManifestFacts {
   /** When its data was read from the origin: the extract's age. */
   dataAsOf?: string;
}

/**
 * The facts a bound manifest entry carries for the extract table named
 * `qualified` (`<destination>.<schema>.<physical>`), matched by its table
 * name, case-insensitively, in full or as `<schema>.<physical>`.
 */
export function extractManifestFactsOf(
   entries:
      | Readonly<
           Record<
              string,
              {
                 tableName: string;
                 dataAsOf?: string;
              }
           >
        >
      | undefined,
   qualified: string,
): ExtractManifestFacts | undefined {
   const full = qualified.toLowerCase();
   const short = full.split(".").slice(1).join(".");
   for (const entry of Object.values(entries ?? {})) {
      const name = entry.tableName.replace(/"/g, "").toLowerCase();
      if (name !== full && name !== short) continue;
      return entry.dataAsOf ? { dataAsOf: entry.dataAsOf } : {};
   }
   return undefined;
}

/** What a statement was admitted on: the snapshot it was checked at, and what it reads. */
interface Admission {
   snapshot: string;
   reads: BoundReads;
}

/** `text` as a date, or undefined. */
function dateOf(text: string | undefined): Date | undefined {
   if (!text) return undefined;
   const at = new Date(text);
   return Number.isNaN(at.getTime()) ? undefined : at;
}

/** The `builtAt` an extract's build stamps on its table's comment. */
function builtAtOfComment(comment: string | undefined): string | undefined {
   if (!comment) return undefined;
   try {
      const builtAt = (
         JSON.parse(comment) as { publisherExtract?: { builtAt?: unknown } }
      ).publisherExtract?.builtAt;
      return typeof builtAt === "string" ? builtAt : undefined;
   } catch {
      return undefined;
   }
}

/**
 * A package's view of one managed connection with its extracts bound: a real
 * connection, carrying the managed connection's identity. Its statements run
 * on the destination's session after {@link ExtractBoundConnection.admit}.
 */
export class ExtractBoundConnection implements Connection {
   /** Extract tables refused at load, by physical name: why. */
   private readonly refusals = new Map<string, string>();
   /** When each extract table was built, once found (a generational table never changes). */
   private readonly builtAtOf = new Map<string, Date>();
   /** Predictions in flight or made, by physical name. */
   private readonly predictions = new Map<
      string,
      Promise<
         { columns: ExtractColumn[]; refused?: string } | { error: string }
      >
   >();

   constructor(
      private readonly args: {
         name: string;
         managed: Connection;
         env: ExtractEnvironment;
         destination: ExtractDestination | undefined;
         /** Why there is no destination, when there is none. */
         unreachable?: string;
         targets: ReadonlyMap<string, BoundTarget>;
         digest: string;
         predictor: ExtractColumnPredictor;
         compile: (d: ExtractDeclaration) => Promise<CompiledExtractQuery>;
         /** The host's manifest entry for a table, by its qualified name. */
         manifestFacts: (qualified: string) => ExtractManifestFacts | undefined;
      },
   ) {
      recordExtractBoundConnection(this, args.managed, () => this.scope());
   }

   get name(): string {
      return this.args.name;
   }

   get dialectName(): string {
      return this.args.managed.dialectName;
   }

   getDigest(): string {
      return this.args.digest;
   }

   /** The physical tables this binding binds, lower case. */
   get boundTables(): ReadonlySet<string> {
      return new Set([...this.args.targets.values()].map((t) => t.physical));
   }

   /** Each physical table this binding binds, lower case, to the target it binds (`credible.orders`). */
   get boundTargets(): ReadonlyMap<string, string> {
      return new Map(
         [...this.args.targets.values()].map((t) => [
            t.physical,
            `${this.args.name}.${t.declaration.target}`,
         ]),
      );
   }

   /** The schemas the managed connection may read, lower case, the extract schema never among them. */
   private readable(): ReadonlySet<string> {
      const schemas = managedSchemasOf(this.args.managed) ?? MAIN_ONLY;
      const extractSchema = this.args.destination?.schema.toLowerCase();
      return new Set(
         [...schemas]
            .map((s) => s.toLowerCase())
            .filter((s) => s !== extractSchema),
      );
   }

   /**
    * What this connection's statements may name; undefined with no
    * destination, when it reads through the managed connection itself, held
    * to that connection's own scope.
    */
   private scope(): BoundCatalogScope | undefined {
      const destination = this.args.destination;
      if (!destination) return undefined;
      return {
         catalog: destination.name.toLowerCase(),
         schemas: this.readable(),
         extractSchema: destination.schema.toLowerCase(),
         extracts: this.boundTables,
      };
   }

   /** The declared target a `.table()` path names, when it names one. */
   private targetOf(path: string): BoundTarget | undefined {
      const placed = destinationTablePath(path, {
         connection: this.args.name,
         destination: "x",
         schemas: MAIN_ONLY,
      });
      if (!placed) return undefined;
      const [, schema, table] = placed.split(".");
      return schema.toLowerCase() === "main"
         ? this.args.targets.get(table.toLowerCase())
         : undefined;
   }

   /** The destination's connection now: a pool member of the current generation. */
   private async destinationConnection(): Promise<Connection> {
      const destination = this.args.destination;
      if (!destination) {
         throw new BadRequestError(
            this.args.unreachable ?? "extract-destination-unreachable",
         );
      }
      return (await this.args.env
         .destinationConfig()
         .connections.lookupConnection(destination.name)) as Connection;
   }

   async fetchSchemaForTables(
      tables: Record<string, string>,
      options: FetchSchemaOptions,
   ): Promise<{
      schemas: Record<string, TableSourceDef>;
      errors: Record<string, string>;
   }> {
      const schemas: Record<string, TableSourceDef> = {};
      const errors: Record<string, string> = {};
      const pending: Record<string, string> = {};
      for (const [key, path] of Object.entries(tables)) {
         const target = this.targetOf(path);
         if (target) {
            const read = await this.targetSchema(key, path, target, options);
            if ("error" in read) errors[key] = read.error;
            else schemas[key] = read.schema;
            continue;
         }
         pending[key] = path;
      }
      if (Object.keys(pending).length === 0) return { schemas, errors };
      // No destination: the managed connection reads its own tables, as it
      // would with no extract declared; only the targets fail.
      if (!this.args.destination) {
         const own = await this.args.managed.fetchSchemaForTables(
            pending,
            options,
         );
         return {
            schemas: { ...schemas, ...own.schemas },
            errors: { ...errors, ...own.errors },
         };
      }
      const destination = await this.destinationConnection();
      for (const [key, path] of Object.entries(pending)) {
         const moved = this.moved(path);
         if (typeof moved !== "string") {
            errors[key] = moved.error;
            continue;
         }
         const refusal = await managedTablePathRefusal(
            path,
            this.args.name,
            this.readable(),
         );
         if (refusal) {
            errors[key] = managedCatalogMessage(
               "A .table() source",
               this.args.name,
               refusal,
            );
            continue;
         }
         const [catalog, schema, table] = moved.split(".");
         const readable = await managedTablesReadableOn(
            destination,
            this.args.managed,
            { connection: this.args.name, tables: [[catalog, schema, table]] },
         ).catch(() => false);
         if (!readable) {
            errors[key] =
               `${this.args.name}.table('${path}') is not a base table made only of files ${this.args.name} may read`;
            continue;
         }
         const fetched = await destination.fetchSchemaForTables(
            { [key]: moved },
            options,
         );
         const schemaOf = fetched.schemas[key];
         if (schemaOf) {
            schemas[key] = {
               ...schemaOf,
               connection: this.args.name,
               tablePath: moved,
            };
         } else {
            errors[key] = fetched.errors[key] ?? `no schema for ${path}`;
         }
      }
      return { schemas, errors };
   }

   /** Where a non-target path moves on the destination, or why it may not. */
   private moved(path: string): string | { error: string } {
      const destination = this.args.destination!;
      const placed = destinationTablePath(path, {
         connection: this.args.name,
         destination: destination.name,
         schemas: this.readable(),
      });
      if (!placed) {
         return {
            error: managedCatalogMessage(
               "A .table() source",
               this.args.name,
               `'${path}'`,
            ),
         };
      }
      return placed;
   }

   /** A target's schema: its built table's, else a prediction's. */
   private async targetSchema(
      key: string,
      path: string,
      target: BoundTarget,
      options: FetchSchemaOptions,
   ): Promise<{ schema: TableSourceDef } | { error: string }> {
      const declared = `${this.args.name}.${target.declaration.target}`;
      if (target.unaddressable) {
         return { error: `${declared}: ${target.unaddressable}` };
      }
      if (!this.args.destination) {
         return {
            error: `extract-destination-unreachable: ${declared}: no storage destination builds extracts for ${this.args.name}: configure one over its catalog whose destinationSchema is not main or a schema ${this.args.name} reads`,
         };
      }
      const destination = await this.destinationConnection();
      const built = await destination
         .fetchSchemaForTables({ [key]: target.qualified }, options)
         .catch(() => undefined);
      const schemaOf = built?.schemas[key];
      if (schemaOf) {
         this.refusals.delete(target.physical);
         return {
            schema: {
               ...schemaOf,
               connection: this.args.name,
               tablePath: target.qualified,
            },
         };
      }
      if (options.refreshTimestamp !== undefined) {
         this.predictions.delete(target.physical);
      }
      // An extract query that reads its own target, directly or through
      // another extract's, would wait on its own prediction.
      const predicting = predictingNow.getStore() ?? new Set<string>();
      if (predicting.has(target.physical)) {
         return {
            error: `${declared}: its extract query reads its own target, directly or through another extract; an extract reads its origin`,
         };
      }
      let predicted = this.predictions.get(target.physical);
      if (!predicted) {
         predicted = predictingNow.run(
            new Set([...predicting, target.physical]),
            () => this.predict(target),
         );
         this.predictions.set(target.physical, predicted);
      }
      const prediction = await predicted;
      if ("error" in prediction) {
         this.predictions.delete(target.physical);
         return { error: prediction.error };
      }
      if (prediction.refused) {
         this.refusals.set(target.physical, prediction.refused);
      } else {
         this.refusals.delete(target.physical);
      }
      const select = prediction.columns
         .map(
            (c) =>
               `CAST(NULL AS ${c.duckdbType}) AS "${c.name.replace(/"/g, '""')}"`,
         )
         .join(", ");
      const struct = await destination.fetchSchemaForSQLStruct(
         {
            connection: this.args.destination.name,
            selectStr: `SELECT ${select}`,
         } as Parameters<Connection["fetchSchemaForSQLStruct"]>[0],
         {},
      );
      if (struct.error || !struct.structDef) {
         return {
            error: `${declared}: its predicted columns do not describe (${struct.error ?? "no schema"})`,
         };
      }
      const def = struct.structDef as SQLSourceDef;
      return {
         schema: {
            type: "table",
            name: `${this.args.name}:${path}`,
            dialect: def.dialect,
            connection: this.args.name,
            tablePath: target.qualified,
            fields: def.fields,
         } as TableSourceDef,
      };
   }

   private async predict(
      target: BoundTarget,
   ): Promise<
      { columns: ExtractColumn[]; refused?: string } | { error: string }
   > {
      const declared = `${this.args.name}.${target.declaration.target}`;
      let compiled: CompiledExtractQuery;
      try {
         compiled = await this.args.compile(target.declaration);
      } catch (error) {
         return {
            error: `${declared}: its extract query ${target.declaration.queryName} does not compile on its own (${error instanceof Error ? error.message.split("\n")[0] : String(error)})`,
         };
      }
      const prediction = await this.args.predictor.predict(
         compiled,
         target.declaration,
      );
      return "refused" in prediction
         ? {
              columns: prediction.standIn,
              refused: `${prediction.refused.code}: ${prediction.refused.message}`,
           }
         : { columns: prediction.columns };
   }

   async fetchSchemaForSQLStruct(): Promise<{ error: string }> {
      return {
         error: `extract-raw-sql: ${this.args.name}.sql() is refused in a package that declares extracts into ${this.args.name}: its SQL would run on the destination's session, which reads every package's tables`,
      };
   }

   /**
    * Refuse `sql` unless it may run here (the module comment says what it
    * may read), and unless every extract table it reads can answer. Returns
    * the check to run again once the statement has run.
    */
   async admit(sql: string, destination: Connection): Promise<Admission> {
      const scope = this.scope()!;
      const read = await boundCatalogReads(sql, scope);
      if ("refused" in read) {
         throw new BadRequestError(
            managedCatalogMessage(
               "A statement",
               this.args.name,
               `${read.refused}, which a package's extracts may not read`,
            ),
         );
      }
      // A declared target's name in `main` is never read in its place.
      const targets = new Set(this.args.targets.keys());
      const decoy = read.reads.moved.find(
         ([schema, table]) => schema === "main" && targets.has(table),
      );
      if (decoy) {
         const target = this.args.targets.get(decoy[1])!;
         throw this.unavailable(
            "EXTRACT_NOT_BUILT",
            target,
            `${this.args.name}.main.${decoy[1]} is not the extract`,
         );
      }
      const snapshot = await this.snapshotOf(destination);
      await this.checkTables(read.reads, destination, scope);
      return { snapshot, reads: read.reads };
   }

   /**
    * After a statement ran: when the catalog committed a snapshot since the
    * check, check its tables again, and refuse the answer when a table is no
    * longer what it was checked to be. The check and the statement are two
    * statements on a session other statements share, so a writer could
    * swap a table for a view between them; this closes that window to a swap
    * made and undone within the one statement.
    */
   private async recheck(
      admission: Admission,
      destination: Connection,
   ): Promise<void> {
      const now = await this.snapshotOf(destination);
      if (now === admission.snapshot) return;
      await this.checkTables(admission.reads, destination, this.scope()!);
   }

   /** The destination catalog's current snapshot id. */
   private async snapshotOf(destination: Connection): Promise<string> {
      const d = this.args.destination!;
      const rows = (
         await runInternalSQL(
            destination,
            `SELECT id FROM "${d.name.replace(/"/g, '""')}".current_snapshot()`,
         )
      ).rows as { id?: unknown }[];
      return String(rows[0]?.id);
   }

   /** Every table `reads` names: an extract that can answer, a moved table in scope. */
   private async checkTables(
      reads: BoundReads,
      destination: Connection,
      scope: BoundCatalogScope,
   ): Promise<void> {
      if (reads.extracts.length > 0) {
         await this.admitExtracts(reads.extracts, destination);
      }
      if (reads.moved.length > 0) {
         const ok = await managedTablesReadableOn(
            destination,
            this.args.managed,
            {
               connection: this.args.name,
               tables: reads.moved.map(
                  ([s, t]) => [scope.catalog, s, t] as const,
               ),
            },
         ).catch(() => false);
         if (!ok) {
            throw new BadRequestError(
               `A statement on ${this.args.name} reads a table that is not a base table made only of files ${this.args.name} may read`,
            );
         }
      }
   }

   private unavailable(
      reason: ExtractUnavailableReason,
      target: BoundTarget,
      detail?: string,
      facts?: ConstructorParameters<typeof ExtractUnavailableError>[4],
   ): ExtractUnavailableError {
      return new ExtractUnavailableError(
         reason,
         `${this.args.name}.${target.declaration.target}`,
         {
            queryName: target.declaration.queryName,
            modelPath: target.declaration.modelPath,
         },
         detail,
         facts,
      );
   }

   /** The bound target of physical table `physical`, this binding's. */
   private targetByPhysical(physical: string): BoundTarget | undefined {
      for (const t of this.args.targets.values()) {
         if (t.physical === physical) return t;
      }
      return undefined;
   }

   private async admitExtracts(
      physicals: readonly string[],
      destination: Connection,
   ): Promise<void> {
      const facts = await this.extractFacts(physicals, destination);
      for (const physical of new Set(physicals)) {
         // The statement check admits only this binding's tables.
         const target = this.targetByPhysical(physical)!;
         const fact = facts.get(physical);
         const refused = this.refusals.get(physical);
         if (refused) {
            throw this.unavailable("EXTRACT_REFUSED", target, refused, {
               findingCode: refused.split(":")[0],
            });
         }
         if (!fact?.exists) throw this.unavailable("EXTRACT_NOT_BUILT", target);
         if (!fact.baseTable) {
            throw this.unavailable(
               "EXTRACT_NOT_BUILT",
               target,
               "its table is not a base table",
            );
         }
         // freshness.max comes from the declaration alone; no default.
         const max = target.declaration.freshnessMax;
         if (max === undefined) continue;
         const limit = freshnessWindowSeconds(max)!;
         const builtAt = await this.builtAt(target, destination, fact.comment);
         if (builtAt === undefined) {
            throw this.unavailable(
               "EXTRACT_EXPIRED",
               target,
               `its table's age cannot be read, and freshness.max="${max}" holds`,
               { freshnessMaxSeconds: limit },
            );
         }
         const ageSeconds = (Date.now() - builtAt.getTime()) / 1000;
         if (ageSeconds > limit) {
            throw this.unavailable(
               "EXTRACT_EXPIRED",
               target,
               `built ${Math.round(ageSeconds)}s ago; freshness.max="${max}"`,
               { builtAt: builtAt.toISOString(), freshnessMaxSeconds: limit },
            );
         }
      }
   }

   /** Whether each extract table exists and is a base table, now, and its comment. */
   private async extractFacts(
      physicals: readonly string[],
      destination: Connection,
   ): Promise<Map<string, ExtractTableFacts>> {
      const d = this.args.destination!;
      const names = [...new Set(physicals)].map(literal).join(", ");
      const where =
         `lower(database_name) = ${literal(d.name.toLowerCase())} ` +
         `AND lower(schema_name) = ${literal(d.schema.toLowerCase())} `;
      const rows = (
         await runInternalSQL(
            destination,
            `SELECT lower(table_name) AS t, 'BASE TABLE' AS table_type, comment FROM duckdb_tables() WHERE ${where}AND lower(table_name) IN (${names}) ` +
               `UNION ALL SELECT lower(view_name) AS t, 'VIEW' AS table_type, comment FROM duckdb_views() WHERE ${where}AND lower(view_name) IN (${names})`,
         )
      ).rows as { t?: unknown; table_type?: unknown; comment?: unknown }[];
      const facts = new Map<string, ExtractTableFacts>();
      for (const row of rows) {
         const t = String(row.t);
         const known = facts.get(t);
         facts.set(t, {
            exists: true,
            // Two rows of one name is not one base table.
            baseTable: !known && row.table_type === "BASE TABLE",
            ...(typeof row.comment === "string"
               ? { comment: row.comment }
               : {}),
         });
      }
      return facts;
   }

   /**
    * When an extract table was built, first found of:
    *
    * - the host's manifest entry for it (`dataAsOf`), which a
    *   control plane writes when it binds the table;
    * - the table's own comment, `{"publisherExtract":{"builtAt":"<ISO>"}}`,
    *   which its build writes in the transaction that creates it: durable,
    *   since a comment outlives the catalog's snapshot expiry;
    * - the catalog snapshot that created it, which snapshot expiry drops.
    *
    * A generational table is created once and never refreshed in place, so
    * the first answer found is kept for the table's life.
    */
   private async builtAt(
      target: BoundTarget,
      destination: Connection,
      comment: string | undefined,
   ): Promise<Date | undefined> {
      const known = this.builtAtOf.get(target.physical);
      if (known) return known;
      const manifest = this.args.manifestFacts(target.qualified);
      const found =
         dateOf(manifest?.dataAsOf) ??
         dateOf(builtAtOfComment(comment)) ??
         (await this.createdAt(target.physical, destination));
      if (found) this.builtAtOf.set(target.physical, found);
      return found;
   }

   /** The catalog snapshot that created `physical`, while snapshots keep it. */
   private async createdAt(
      physical: string,
      destination: Connection,
   ): Promise<Date | undefined> {
      const d = this.args.destination!;
      const created = `${d.schema.toLowerCase()}.${physical}`;
      try {
         const rows = (
            await runInternalSQL(
               destination,
               `SELECT epoch_ms(max(snapshot_time)) AS at FROM ducklake_snapshots(${literal(d.name)}) ` +
                  `WHERE list_contains(changes['tables_created'], ${literal(created)})`,
            )
         ).rows as { at?: unknown }[];
         const at = Number(rows[0]?.at);
         return Number.isFinite(at) && at > 0 ? new Date(at) : undefined;
      } catch {
         return undefined;
      }
   }

   async runSQL(
      sql: string,
      options?: RunSQLOptions,
   ): Promise<MalloyQueryData> {
      if (!this.args.destination) return this.args.managed.runSQL(sql, options);
      const destination = await this.destinationConnection();
      const admission = await this.admit(sql, destination);
      const result = await destination.runSQL(sql, options);
      await this.recheck(admission, destination);
      return result;
   }

   async *runSQLStream(
      sql: string,
      options?: RunSQLOptions,
   ): AsyncIterableIterator<QueryRecord> {
      if (!this.args.destination) {
         const managed = this.args.managed;
         if (managed.canStream()) {
            yield* managed.runSQLStream(sql, options);
         } else {
            yield* (await managed.runSQL(sql, options)).rows;
         }
         return;
      }
      const destination = await this.destinationConnection();
      const admission = await this.admit(sql, destination);
      if (!destination.canStream()) {
         const result = await destination.runSQL(sql, options);
         await this.recheck(admission, destination);
         for (const row of result.rows) yield row;
         return;
      }
      yield* destination.runSQLStream(sql, options);
      // The stream ends in an error, never complete, when the recheck fails.
      await this.recheck(admission, destination);
   }

   async estimateQueryCost(sql: string): Promise<QueryRunStats> {
      if (!this.args.destination) {
         return this.args.managed.estimateQueryCost(sql);
      }
      const destination = await this.destinationConnection();
      await this.admit(sql, destination);
      return destination.estimateQueryCost(sql);
   }

   isPool(): this is PooledConnection {
      return false;
   }

   canPersist(): this is PersistSQLResults {
      return false;
   }

   canStream(): this is StreamingConnection {
      return true;
   }

   async fetchMetadata(): Promise<Record<string, never>> {
      return {};
   }

   async fetchTableMetadata(): Promise<Record<string, never>> {
      return {};
   }

   /** Owns nothing: the managed connection and the destination are the environment's. */
   async close(): Promise<void> {}

   async idle(): Promise<void> {}
}

/** The binder of each package config that has one. */
const binders = new WeakMap<object, ExtractBinder>();

/** A main-thread compile's own scan (a what-if's), over the served one. */
const whatIf = new AsyncLocalStorage<{
   binder: ExtractBinder;
   scan: ExtractScan;
}>();

/** The extract binder of package config `config`, when its package has one. */
export function extractBinderOf(
   config: MalloyConfig | object | undefined,
): ExtractBinder | undefined {
   return config ? binders.get(config) : undefined;
}

/**
 * A package's extract bindings: which targets it declares, read at each
 * compile, and the bound connection each set of targets compiles against.
 */
export class ExtractBinder {
   /** The scan the package's served models were compiled from. */
   private adopted: ExtractScan | undefined;
   private first: Promise<ExtractScan> | undefined;
   /** Bound connections, by managed connection object, then binding key. */
   private readonly bound = new WeakMap<
      object,
      Map<string, ExtractBoundConnection>
   >();
   /**
    * Each scan's bound connection by name, with the managed connection and
    * destination it was bound over: a query's lookup reads it, and hashes
    * nothing again, until either changes.
    */
   private readonly resolved = new WeakMap<
      ExtractScan,
      Map<
         string,
         { managed: Connection; destination: string; bound: Connection }
      >
   >();

   constructor(
      private readonly pkg: ExtractPackage,
      private readonly env: ExtractEnvironment,
      /** The package's connections with no binding: the environment's and its sandbox. */
      private readonly base: (name?: string) => Promise<Connection>,
      private readonly predictor: ExtractColumnPredictor = malloyTypePredictor,
   ) {}

   /**
    * The host's manifest entries for the package's extract tables, by
    * qualified name: set by the package once it loads, read per statement.
    */
   private manifestFacts:
      | ((qualified: string) => ExtractManifestFacts | undefined)
      | undefined;

   /** Read extract tables' manifest entries through `read`. */
   setManifestFacts(
      read: (qualified: string) => ExtractManifestFacts | undefined,
   ): void {
      this.manifestFacts = read;
   }

   /** Bind `config`'s lookups through this binder. */
   register(config: MalloyConfig): this {
      binders.set(config, this);
      return this;
   }

   /**
    * The package's declarations, read now from disk and `overlay`. Throws
    * {@link ExtractDeclarationError} when any cannot be bound.
    */
   async scan(overlay?: ReadonlyMap<string, string>): Promise<ExtractScan> {
      const scan = await scanExtracts({
         packagePath: this.pkg.packagePath,
         ...(overlay && overlay.size > 0 ? { overlay } : {}),
      });
      if (scan.findings.length > 0) {
         throw new ExtractDeclarationError(scan.findings);
      }
      return scan;
   }

   /**
    * Serve `scan`'s bindings: the package's models were just installed from
    * a compile under it, so its queries now look their connections up
    * through it.
    */
   async adopt(scan: ExtractScan): Promise<void> {
      this.adopted = scan;
   }

   /** The adopted scan, read from disk once when no compile has adopted one. */
   private async current(): Promise<ExtractScan> {
      if (this.adopted) return this.adopted;
      this.first ??= this.scan().then(async (scan) => {
         if (!this.adopted) await this.adopt(scan);
         return this.adopted ?? scan;
      });
      // A failed read is not kept: the next lookup reads again.
      this.first.catch(() => {
         this.first = undefined;
      });
      return this.first;
   }

   /**
    * The served models' declarations. Throws when they cannot be read: a
    * caller fails closed, never as if the package declared none.
    */
   async declarations(): Promise<readonly ExtractDeclaration[]> {
      return (await this.current()).declarations;
   }

   /**
    * The targets `connection` binds in the served models' scan, lower case.
    * Throws when the scan cannot be read, never answering none.
    */
   async targetsOf(connection: string): Promise<ReadonlySet<string>> {
      const scan = await this.current();
      return new Set(
         scan.declarations
            .filter((d) => d.connection === connection)
            .map((d) => d.target.toLowerCase()),
      );
   }

   /**
    * Every physical table the served models' scan binds, lower case, to the
    * target it binds (`credible.orders`). Throws when the scan cannot be
    * read or a declaring connection cannot be looked up, never answering
    * none.
    */
   async boundPhysicals(): Promise<ReadonlyMap<string, string>> {
      const scan = await this.current();
      const out = new Map<string, string>();
      for (const name of new Set(scan.declarations.map((d) => d.connection))) {
         const bound = await this.lookup(name, scan);
         if (bound instanceof ExtractBoundConnection) {
            for (const [physical, target] of bound.boundTargets) {
               out.set(physical, target);
            }
         }
      }
      return out;
   }

   /**
    * `name`'s bound connection under `scan` (the served one when absent), or
    * undefined when `scan` declares no extract into it.
    */
   async lookup(
      name: string,
      scan?: ExtractScan,
   ): Promise<Connection | undefined> {
      const scoped = whatIf.getStore();
      const s =
         scan ??
         (scoped?.binder === this ? scoped.scan : undefined) ??
         (await this.current());
      const declared = s.declarations.filter((d) => d.connection === name);
      if (declared.length === 0) return undefined;
      const managed = await this.base(name);
      const candidate = isManagedConnection(managed)
         ? destinationFor(
              name,
              connectionConfigOf(managed) as ApiConnection | undefined,
              this.env.destinations(),
           )
         : undefined;
      // Extracts built where the managed connection itself reads (its `main`,
      // the default destination schema, or a readable schema) would be read by
      // every package through it, with no binding's check.
      const sharedSchema =
         candidate !== undefined &&
         [...(managedSchemasOf(managed) ?? MAIN_ONLY)].some(
            (s) => s.toLowerCase() === candidate.schema.toLowerCase(),
         );
      const destination = sharedSchema ? undefined : candidate;
      const destinationKey = `${destination?.name ?? ""}\u0000${destination?.schema ?? ""}`;
      const memo = this.resolved.get(s)?.get(name);
      if (memo?.managed === managed && memo.destination === destinationKey) {
         return memo.bound;
      }
      const remember = (bound: Connection): Connection => {
         let byName = this.resolved.get(s);
         if (!byName) {
            byName = new Map();
            this.resolved.set(s, byName);
         }
         byName.set(name, { managed, destination: destinationKey, bound });
         return bound;
      };
      const unreachable = !isManagedConnection(managed)
         ? `into="${name}.…": ${name} is not a managed database`
         : sharedSchema
           ? `into="${name}.…": the storage destination over ${name}'s catalog builds into schema ${candidate!.schema}, which ${name} itself reads; give the destination its own destinationSchema`
           : !destination
             ? `into="${name}.…": no storage destination is over ${name}'s catalog`
             : undefined;
      const targets = new Map<string, BoundTarget>();
      for (const d of declared) {
         const identities: Record<string, string> = {};
         const missing: string[] = [];
         for (const c of d.readsConnections) {
            // Its data identity, never a credential: a rotated password or
            // key keeps the extract's table (extract_connection_identity.ts).
            // One that does not resolve, or has none, is never hashed: the
            // address would move when it did.
            const config = await this.base(c).then(
               (conn) => ({
                  config: connectionConfigOf(conn) as ApiConnection | undefined,
               }),
               () => undefined,
            );
            const found = config
               ? connectionIdentityOf(c, config.config, this.env.root)
               : { missing: ["a configuration (it does not resolve)"] };
            if ("missing" in found) {
               const fields = found.missing.join(", ");
               missing.push(
                  `extract-connection-identity-incomplete: ${d.queryName} reads ${c}, whose configuration does not say which dataset it reaches (${fields}): an extract's table name hashes that, so set ${fields} on ${c}`,
               );
            } else {
               identities[c] = found.identity;
            }
            for (const read of d.tableReads ?? []) {
               if (read.connection !== c) continue;
               const unqualified = unqualifiedRead(
                  d.queryName,
                  c,
                  read.path,
                  config?.config?.type,
               );
               if (unqualified) missing.push(unqualified);
            }
         }
         const physical =
            missing.length > 0
               ? `${d.target.toLowerCase()}__xunaddressable`
               : extractPhysicalName({
                    environmentName: this.env.environmentName,
                    packageName: this.pkg.packageName,
                    declaration: d,
                    connectionIdentities: identities,
                 });
         targets.set(d.target.toLowerCase(), {
            declaration: d,
            physical,
            qualified: `${destination?.name ?? name}.${destination?.schema ?? "main"}.${physical}`,
            ...(missing.length > 0
               ? {
                    unaddressable: missing.join("; "),
                 }
               : {}),
         });
      }
      const key = JSON.stringify([
         destination?.name ?? null,
         destination?.schema ?? null,
         [...targets.values()]
            .map((t) => [t.declaration.target.toLowerCase(), t.physical])
            .sort(),
      ]);
      let byKey = this.bound.get(managed);
      if (!byKey) {
         byKey = new Map();
         this.bound.set(managed, byKey);
      }
      const known = byKey.get(key);
      if (known) return remember(known);
      const digest = `extract:${createHash("sha256")
         .update(
            JSON.stringify([
               this.env.environmentName,
               this.pkg.packageName,
               key,
               managed.getDigest(),
            ]),
         )
         .digest("hex")
         .slice(0, 32)}`;
      const bound = new ExtractBoundConnection({
         name,
         managed,
         env: this.env,
         destination,
         ...(unreachable ? { unreachable } : {}),
         targets,
         digest,
         predictor: this.predictor,
         compile: (d) => this.compile(d, s),
         manifestFacts: (qualified) => this.manifestFacts?.(qualified),
      });
      byKey.set(key, bound);
      // Physical names are computable from the model, so naming them leaks
      // nothing; isolation rests on the scope checks, not on the name.
      for (const t of targets.values()) {
         logger.info("Extract target bound", {
            environmentName: this.env.environmentName,
            packageName: this.pkg.packageName,
            target: `${name}.${t.declaration.target}`,
            table: t.qualified,
            ...(unreachable ? { unreachable } : {}),
         });
      }
      return remember(bound);
   }

   /**
    * Run `fn`, a main-thread compile of the package with `overlay` in place
    * of (or beside) its files on disk, against the targets that text
    * declares: a what-if binds its own edit, never the served models'.
    */
   async withWhatIf<T>(
      overlay: ReadonlyMap<string, string>,
      fn: () => Promise<T>,
   ): Promise<T> {
      const scan = await this.scan(overlay);
      return whatIf.run({ binder: this, scan }, fn);
   }

   /** A compile's connections under `scan`: its bound ones, else the package's own. */
   connectionsFor(scan: ExtractScan): LookupConnection<Connection> {
      return {
         lookupConnection: async (name?: string) =>
            (name !== undefined && name !== "duckdb"
               ? await this.lookup(name, scan)
               : undefined) ?? this.base(name),
      };
   }

   /** The extract query compiled on its own, from its declaration's text. */
   private async compile(
      d: ExtractDeclaration,
      scan: ExtractScan,
   ): Promise<CompiledExtractQuery> {
      const runtime = new Runtime({
         urlReader: {
            readURL: async () => {
               throw new Error("an extract query compiles from its own text");
            },
         },
         connections: this.connectionsFor(scan),
      });
      const prepared = await runtime
         .loadModel(d.compileText)
         .loadQueryByName(d.queryName)
         .getPreparedResult();
      return {
         sql: prepared.sql,
         connectionName: prepared.connectionName,
         fields: prepared.resultExplore.structDef.fields,
      };
   }
}
