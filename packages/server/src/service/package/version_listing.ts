// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a package shows of itself without reading a model. It is worked out once,
 * over all models of the version, and its version file holds it.
 *
 * It follows from the version's files and inputs alone. What a setting, a
 * connection or a bound table decides is not here: the package works that out from
 * the facts that are.
 *
 * It is of every file, those hidden from discovery too. Who shows it to a caller
 * filters it as `Package` does.
 */

import type { Connection, LookupConnection } from "@malloydata/malloy";
import type { components } from "../../api";
import type {
   MaterializationConfigInput,
   StoredTables,
} from "../materialization";
import type { ExtractBinder } from "../extracts/extract_binding";
import type { CheckRead } from "../inputs/binding_check";
import type { ModelReads } from "../inputs/model_reads";
import type { PhysicalTableRead } from "../model/physical_table_reads";
import type { LoadPackageOutcome } from "./load/package_load_pool";
import type {
   EntitiesDegradation,
   recordEntitiesFindings,
   recordIndexUpstreamsUnknown,
} from "../../package_load_metrics";
import type { AuthorSqlWarning } from "../duckdb/duckdb_lockdown";
import type { AuthorSqlInventory } from "../model/author_sql_inventory";
import type { WorkflowsRead } from "./load/protocol";
import type { PackageRetrievalSettings } from "./package_retrieval_settings";
import type {
   ReportDiscoveryDuring,
   ReportDiscoverySummary,
   ReportFileStatus,
} from "../reports/report_metrics";
import type { ReportLayout } from "../reports/report";
import type { ServedReportManifest } from "../reports/report_manifest";

type Schemas = components["schemas"];
type Warning = NonNullable<Schemas["Package"]["warnings"]>[number];

export interface VersionListing {
   entities: Schemas["ModelEntities"][];
   /** Absent: nothing that is published is classified. */
   classification?: Schemas["ClassificationSummary"];
   /** Each file with an artifact tag and each `.malloynb`, in the order of their paths. */
   reports: {
      path: string;
      status: ReportFileStatus;
      /** Its file's name, to show. */
      name: string;
      report?: ListedReport;
   }[];
   /** By the path of a model file, the package's files that it imports itself. */
   imports: Record<string, string[]>;
   /** Which sources read each input, for a finding to name them. */
   readers: Pick<
      CheckRead,
      | "connectionName"
      | "handle"
      | "kind"
      | "sources"
      | "plainSources"
      | "typeConflicts"
      | "extractTarget"
   >[];
   /**
    * By the path of a model file, each source and query that its model holds, with
    * the keys of the inputs it reads, also through its joins and its base.
    */
   reaches: Record<string, Record<string, string[]>>;
   /**
    * Of those of {@link reaches} that a caller may query, by the key of each
    * table, the columns that they read (`columnsBySource`).
    */
   columnsRead?: Record<
      string,
      Record<string, Record<string, readonly string[]>>
   >;
   /**
    * By an extract's target, `<connection>.<name>`, the schema that the version
    * was compiled over of its copy, the `inputKey` of that copy in a save, and
    * `hasRule`, which decides whether a copy that differs is refused or only
    * reported.
    */
   copies?: Record<string, { key: string; schema: object; hasRule: boolean }>;
   /** By the path of a model file, the names that its model GET shows. No `names`: all. */
   published: Record<string, { onSurface: boolean; names?: string[] }>;
   /** The files that say what the package publishes, though one does not compile. */
   curation: string[];
   /** What the names on the surface are declared as: `name@file`, sorted. Empty: it curates nothing. */
   declaredOnSurface: string[];
   /** Of the texts of its model files and of its workflows. */
   sourceContentSha: string;
   /** A model carries a gate, or cannot say whether it does. */
   mayGate: boolean;
   queryMetadata: Required<
      Pick<MaterializationConfigInput, "declarations" | "effectiveMerges">
   >;
   /** Which of them are of a table that Publisher wrote, the bound tables say. */
   physicalTableReads: [modelPath: string, reads: PhysicalTableRead[]][];
   /**
    * Why no load may serve the version, each a full text for the author. Empty: a load
    * may. What depends on a connection's settings is not here, since they change.
    */
   refusals: string[];
   /** Why a server without an LLM does not load it, where its manifest needs one. */
   needsLlm?: string;
   /** By what they are about, for a package lists its warnings in a fixed order. */
   warnings: {
      renderTags: Warning[];
      entities: Warning[];
      notebookCells: Warning[];
      reports: Warning[];
      /** Those that refuse a publish among them, with the severity `error`. */
      nearMisses: Warning[];
      /** Empty files, old formats, filters, classes, joins past a gate, and gates. */
      models: Warning[];
      oldDuckDBSql: Warning[];
      /** Raw SQL that loads though it is written in a way that a source may not be. */
      authorSql: Warning[];
      brokenSurface: Warning[];
   };
}

/** What is served of a report. Its text is in its save. */
export interface ListedReport {
   layout: ReportLayout;
   /** Absent on a `.malloynb`. */
   manifest?: ServedReportManifest & { error?: string };
   title?: string;
   description?: string;
   error?: string;
}

/** A version, by what was compiled of its files. */
export interface VersionToList {
   environmentName: string;
   packageName: string;
   /** The version's own folder. */
   folder: string;
   /** Its model files, each in {@link files} once. */
   paths: readonly string[];
   files: AsyncGenerator<{
      path: string;
      /** Absent: what it reads could not be read. */
      compiled?: LoadPackageOutcome["models"][number];
      /** What its model reads. Absent: it has no model. */
      reads?: Pick<ModelReads, "reaches" | "ruled">;
      renderTags: readonly Pick<Warning, "subject" | "message" | "severity">[];
   }>;
   /** The connections by their names and dialects alone. */
   dialects: LookupConnection<Connection>;
   /** Absent, or failed: no file could be planned. */
   stored?:
      | Pick<StoredTables, "plan" | "indexes" | "indexFreshness">
      | { failed: string };
   /** Its host asked whether the version could be published: no metric counts it. */
   dryRun?: boolean;
   /** What the files were compiled over. */
   inputs?: readonly {
      kind: string;
      connection: string;
      schema: object | null;
   }[];
   /** What the package extracts into, once its files are compiled. */
   extractTargets?(): Readonly<ReturnType<ExtractBinder["queryTargets"]>>;
}

/** A {@link VersionToList} whose saves are on disk, as plain data: it crosses to the worker as it is. */
export interface ListingJob
   extends Pick<
      VersionToList,
      | "environmentName"
      | "packageName"
      | "folder"
      | "stored"
      | "dryRun"
      | "inputs"
   > {
   /** The folder of the saves. */
   directory: string;
   made: {
      path: string;
      /** Null: no save is of it. */
      key: string | null;
      state: string;
      reads?: Pick<ModelReads, "reaches" | "ruled">;
   }[];
   dialects: [connection: string, dialect: string][];
   targets: Readonly<ReturnType<ExtractBinder["queryTargets"]>>;
}

/** The SQL that each model file's authors wrote, by its path. */
export type AuthorSqlOfModels = (readonly [
   modelPath: string,
   AuthorSqlInventory,
])[];

export interface AuthorSqlVerdict {
   /** One a line. */
   refusals: string;
   /** What loads with a warning, by the file it was met in. */
   warned: [modelPath: string, AuthorSqlWarning][];
}

export type JudgeAuthorSql = (
   authorSql: AuthorSqlOfModels,
) => Promise<AuthorSqlVerdict>;

/** The verdict that the main thread answered. Throws for one of another shape. */
export function authorSqlVerdictOf(answer: unknown): AuthorSqlVerdict {
   const { refusals, warned } = (answer ?? {}) as Partial<AuthorSqlVerdict>;
   if (
      typeof refusals !== "string" ||
      !Array.isArray(warned) ||
      !warned.every(
         (one: unknown) =>
            Array.isArray(one) &&
            typeof one[0] === "string" &&
            typeof one[1]?.code === "string" &&
            typeof one[1].message === "string",
      )
   ) {
      throw new Error("The check of the authors' SQL gave no valid answer.");
   }
   return { refusals, warned };
}

/** What listing a version counts. The thread that has the metrics records it. */
export type ListingCount =
   | ["discoveryMs", during: ReportDiscoveryDuring, ms: number]
   | ["discovery", ReportDiscoverySummary]
   | ["entities", reasons: Parameters<typeof recordEntitiesFindings>[0]]
   | ["degraded", kinds: EntitiesDegradation[]]
   | ["upstreams", reasons: Parameters<typeof recordIndexUpstreamsUnknown>[0]];

/** What listing a version gives. */
export interface ListedVersion {
   listing: VersionListing;
   /**
    * Why its models may not be served, each a full text for the author, in the
    * order in which a publish names them. Empty: they may.
    */
   refusals: string[];
   /** What refuses a publish alone: a load says it as a warning. Empty: nothing. */
   invalidExplores: string;
   /** Its manifest's, which this server may not be able to serve. */
   retrieval: PackageRetrievalSettings;
   /** By model file, for whoever knows the connections to judge. */
   authorSql: AuthorSqlOfModels;
   /** What its manifest declares, for the package that serves the version. */
   workflowsRead: WorkflowsRead;
   counts: ListingCount[];
   ms: Record<"discovery" | "lint" | "entities", number>;
}
