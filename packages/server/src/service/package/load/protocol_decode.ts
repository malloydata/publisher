// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Receiving-side checks for the package-load worker protocol.
 *
 * A worker's result arrives as `unknown` structured-clone data and is hydrated
 * into live `Model`s through casts (`modelDef as ModelDef`, and so on). These
 * checks run first, so a result from a worker on another protocol version, or
 * a model whose envelope is the wrong shape, fails with a
 * {@link PackageLoadProtocolError} naming what was wrong, instead of surfacing
 * later as an unrelated `TypeError` deep inside hydration or a query.
 *
 * They check the envelope only: field presence and kinds, never the Malloy IR
 * inside `modelDef`, which the compiler that produced it already checked. They
 * never copy: a well-formed message is returned as the same object, because
 * `#(authorize)` enforcement depends on the aliasing structured clone preserved
 * inside it (see protocol.ts).
 */

import { decodeContract } from "../../inputs/contract";
import type {
   CompileServedCopyResult,
   MakeSavesResult,
   LoadPackageResult,
   SerializedModel,
} from "./protocol";
import { PACKAGE_LOAD_PROTOCOL_VERSION } from "./protocol";

/**
 * A package-load worker message this thread cannot read: a protocol version
 * mismatch or a malformed payload. An internal failure (a deployment or
 * programming error, never the author's), so it is deliberately not one of the
 * classes `loadOutcomeOrThrow` maps to a 4xx or a retryable 503.
 */
export class PackageLoadProtocolError extends Error {
   constructor(message: string) {
      super(`Package-load worker protocol error: ${message}`);
      this.name = "PackageLoadProtocolError";
   }
}

function isRecord(value: unknown): value is Record<string, unknown> {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

function kindOf(value: unknown): string {
   if (value === null) return "null";
   if (Array.isArray(value)) return "array";
   return typeof value;
}

type Expect = "string" | "number" | "boolean" | "object" | "array" | "string[]";

function matches(value: unknown, expect: Expect): boolean {
   switch (expect) {
      case "string":
         return typeof value === "string";
      case "number":
         return typeof value === "number";
      case "boolean":
         return typeof value === "boolean";
      case "object":
         return isRecord(value);
      case "array":
         return Array.isArray(value);
      case "string[]":
         return (
            Array.isArray(value) && value.every((v) => typeof v === "string")
         );
   }
}

/** Optional fields of a SerializedModel and the kind each must have when set. */
const OPTIONAL_MODEL_FIELDS: ReadonlyArray<[keyof SerializedModel, Expect]> = [
   ["modelDef", "object"],
   ["modelInfo", "object"],
   ["sourceInfos", "array"],
   ["sources", "array"],
   ["queries", "array"],
   ["filterMap", "array"],
   ["givens", "array"],
   ["notebookCells", "array"],
   ["modelSourceText", "string"],
   ["modelCompiledText", "string"],
   ["dataStyles", "object"],
   ["compileDurationMs", "number"],
   ["problems", "array"],
   ["compilationError", "object"],
   ["gateWarnings", "array"],
   ["renderTagResults", "array"],
   ["renderTagResultsDigest", "string"],
   ["entities", "object"],
   ["governsAccess", "boolean"],
   ["annotationFindings", "array"],
   ["authorSql", "object"],
   ["physicalTableReads", "array"],
];

/** The arrays a planned `SerializedModel.entities` carries. */
const PLANNED_ENTITIES_ARRAYS = [
   "untaken",
   "givens",
   "sourceInfos",
   "metadata",
   "entities",
   "findings",
   "fingerprintFailures",
] as const;

/**
 * Check a model's entities plan: its status, that it is this model's, and the
 * kinds of the fields the main thread resolves it by.
 */
function checkEntitiesPlan(
   where: string,
   modelPath: string,
   plan: Record<string, unknown>,
): void {
   if (plan.status !== "planned" && plan.status !== "failed") {
      throw new PackageLoadProtocolError(
         `${where} has an entities plan with status ${JSON.stringify(plan.status) ?? "undefined"}; expected "planned" or "failed"`,
      );
   }
   if (plan.relativePath !== modelPath) {
      throw new PackageLoadProtocolError(
         `${where} has an entities plan for ${JSON.stringify(plan.relativePath) ?? "undefined"}`,
      );
   }
   if (typeof plan.packageRoot !== "string") {
      throw new PackageLoadProtocolError(
         `${where} has an entities plan without a packageRoot`,
      );
   }
   if (plan.status === "failed") {
      if (typeof plan.error !== "string") {
         throw new PackageLoadProtocolError(
            `${where} has a failed entities plan without an error`,
         );
      }
      return;
   }
   if (
      typeof plan.provisional !== "boolean" ||
      typeof plan.durationMs !== "number"
   ) {
      throw new PackageLoadProtocolError(
         `${where} has an entities plan without provisional and durationMs`,
      );
   }
   for (const field of PLANNED_ENTITIES_ARRAYS) {
      if (!Array.isArray(plan[field])) {
         throw new PackageLoadProtocolError(
            `${where} has an entities plan whose ${field} is of kind ${kindOf(plan[field])}; expected array`,
         );
      }
   }
   for (const source of plan.metadata as unknown[]) {
      if (
         !isRecord(source) ||
         typeof source.sourceName !== "string" ||
         !Array.isArray(source.leading) ||
         !Array.isArray(source.trailing) ||
         !Array.isArray(source.joins)
      ) {
         throw new PackageLoadProtocolError(
            `${where} has an entities plan with a source that is not { sourceName, leading[], trailing[], joins[] }`,
         );
      }
   }
}

/**
 * Check one model's envelope and return it, typed, as the same object.
 * Throws {@link PackageLoadProtocolError} naming the first problem found.
 */
export function decodeSerializedModel(raw: unknown): SerializedModel {
   if (!isRecord(raw)) {
      throw new PackageLoadProtocolError(
         `a serialized model must be an object, got ${kindOf(raw)}`,
      );
   }
   if (typeof raw.modelPath !== "string" || raw.modelPath === "") {
      throw new PackageLoadProtocolError(
         `a serialized model has no modelPath (got ${kindOf(raw.modelPath)})`,
      );
   }
   const where = `serialized model "${raw.modelPath}"`;
   if (raw.modelType !== "model" && raw.modelType !== "notebook") {
      throw new PackageLoadProtocolError(
         `${where} has modelType ${JSON.stringify(raw.modelType) ?? "undefined"}; expected "model" or "notebook"`,
      );
   }
   for (const [field, expect] of OPTIONAL_MODEL_FIELDS) {
      const value = raw[field];
      if (value !== undefined && !matches(value, expect)) {
         throw new PackageLoadProtocolError(
            `${where} has ${field} of kind ${kindOf(value)}; expected ${expect}`,
         );
      }
   }
   if (Array.isArray(raw.filterMap)) {
      for (const entry of raw.filterMap) {
         if (
            !Array.isArray(entry) ||
            entry.length !== 2 ||
            typeof entry[0] !== "string" ||
            !Array.isArray(entry[1])
         ) {
            throw new PackageLoadProtocolError(
               `${where} has a filterMap entry that is not a [sourceName, filters[]] pair`,
            );
         }
      }
   }
   if (Array.isArray(raw.notebookCells)) {
      for (const cell of raw.notebookCells) {
         if (
            !isRecord(cell) ||
            (cell.type !== "code" && cell.type !== "markdown") ||
            typeof cell.text !== "string"
         ) {
            throw new PackageLoadProtocolError(
               `${where} has a notebook cell without a code/markdown type and text`,
            );
         }
      }
   }
   if (Array.isArray(raw.physicalTableReads)) {
      for (const read of raw.physicalTableReads) {
         if (
            !isRecord(read) ||
            typeof read.connection !== "string" ||
            typeof read.table !== "string" ||
            typeof read.what !== "string"
         ) {
            throw new PackageLoadProtocolError(
               `${where} has a physical table read that is not { connection, table, what }`,
            );
         }
      }
   }
   if (isRecord(raw.entities)) {
      checkEntitiesPlan(where, raw.modelPath, raw.entities);
   }
   if (isRecord(raw.compilationError)) {
      const { name, message } = raw.compilationError;
      if (typeof name !== "string" || typeof message !== "string") {
         throw new PackageLoadProtocolError(
            `${where} has a compilationError without a name and message`,
         );
      }
   }
   return raw as unknown as SerializedModel;
}

/**
 * Check a `load-package-result` message: its protocol version first, then its
 * envelope and every model in it. Returns the same object.
 */
/** Refuse a message from a worker on another protocol version. */
function checkProtocolVersion(raw: Record<string, unknown>): void {
   if (raw.protocolVersion !== PACKAGE_LOAD_PROTOCOL_VERSION) {
      throw new PackageLoadProtocolError(
         `the worker speaks protocol version ${JSON.stringify(raw.protocolVersion) ?? "undefined"}, ` +
            `this server ${PACKAGE_LOAD_PROTOCOL_VERSION}; the worker bundle ` +
            `was built from a different revision than the server`,
      );
   }
}

/** One model's entry in a refusal's author SQL: its path and its inventory. */
function isAuthorSqlEntry(entry: unknown): boolean {
   if (!Array.isArray(entry) || entry.length !== 2) return false;
   const [modelPath, inventory] = entry;
   return (
      typeof modelPath === "string" &&
      isRecord(inventory) &&
      ["sqlSources", "tablePaths", "expressions", "byConnection"].every((key) =>
         Array.isArray(inventory[key]),
      )
   );
}

/**
 * Check a served-copy compile's result envelope: its protocol version, and
 * exactly one of a `modelDef` object or an `error`.
 */
export function checkCompileServedCopyResult(
   raw: unknown,
): CompileServedCopyResult {
   if (!isRecord(raw)) {
      throw new PackageLoadProtocolError(
         `a compile-served-copy-result must be an object, got ${kindOf(raw)}`,
      );
   }
   checkProtocolVersion(raw);
   const compiled = isRecord(raw.modelDef);
   const failed = isRecord(raw.error) && typeof raw.error.message === "string";
   if (compiled === failed || typeof raw.compileDurationMs !== "number") {
      throw new PackageLoadProtocolError(
         `a compile-served-copy-result must carry exactly one of a modelDef or an error, and its compileDurationMs`,
      );
   }
   return raw as unknown as CompileServedCopyResult;
}

export function checkMakeSavesResult(raw: unknown): MakeSavesResult {
   // A list, of a job that names what to write.
   if (!isRecord(raw) || !(isRecord(raw.answer) || Array.isArray(raw.answer))) {
      throw new PackageLoadProtocolError(
         `a make-saves-result must hold an answer`,
      );
   }
   checkProtocolVersion(raw);
   return raw as unknown as MakeSavesResult;
}

export function checkLoadPackageResult(raw: unknown): LoadPackageResult {
   if (!isRecord(raw)) {
      throw new PackageLoadProtocolError(
         `a load-package-result must be an object, got ${kindOf(raw)}`,
      );
   }
   checkProtocolVersion(raw);
   if (!isRecord(raw.packageMetadata)) {
      throw new PackageLoadProtocolError(
         `a load-package-result has packageMetadata of kind ${kindOf(raw.packageMetadata)}; expected object`,
      );
   }
   if (!Array.isArray(raw.models)) {
      throw new PackageLoadProtocolError(
         `a load-package-result has models of kind ${kindOf(raw.models)}; expected array`,
      );
   }
   if (typeof raw.loadDurationMs !== "number" || !isRecord(raw.timings)) {
      throw new PackageLoadProtocolError(
         `a load-package-result is missing loadDurationMs or timings`,
      );
   }
   if (
      raw.refreshedSchemaKeys !== undefined &&
      !(
         Array.isArray(raw.refreshedSchemaKeys) &&
         raw.refreshedSchemaKeys.every((key) => typeof key === "string")
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has refreshedSchemaKeys that are not strings`,
      );
   }
   if (
      raw.fileDigests !== undefined &&
      !(
         isRecord(raw.fileDigests) &&
         Object.values(raw.fileDigests).every((d) => typeof d === "string")
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has fileDigests that are not strings`,
      );
   }
   if (
      raw.notebookDigests !== undefined &&
      !(
         isRecord(raw.notebookDigests) &&
         Object.values(raw.notebookDigests).every((d) => typeof d === "string")
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has notebookDigests that are not strings`,
      );
   }
   if (
      raw.sourceContentSha !== undefined &&
      typeof raw.sourceContentSha !== "string"
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has a sourceContentSha that is not a string`,
      );
   }
   if (
      raw.indexReach !== undefined &&
      !(
         isRecord(raw.indexReach) &&
         isRecord(raw.indexReach.connectionDigests) &&
         typeof raw.indexReach.storesNothing === "boolean" &&
         Array.isArray(raw.indexReach.roots)
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has an indexReach that is not a reach`,
      );
   }
   if (raw.indexFreshness !== undefined && !Array.isArray(raw.indexFreshness)) {
      throw new PackageLoadProtocolError(
         `a load-package-result has an indexFreshness that is not a list`,
      );
   }
   const workflowsRead = raw.packageMetadata.workflowsRead;
   if (
      workflowsRead !== undefined &&
      !(
         isRecord(workflowsRead) &&
         isRecord(workflowsRead.walk) &&
         workflowsRead.walk.workflows instanceof Map &&
         workflowsRead.walk.sets instanceof Map
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has a workflowsRead that is not a walk`,
      );
   }
   if (
      raw.refused !== undefined &&
      !(
         isRecord(raw.refused) &&
         typeof raw.refused.gateText === "string" &&
         raw.refused.gateText !== "" &&
         Array.isArray(raw.refused.authorSql) &&
         raw.refused.authorSql.every(isAuthorSqlEntry)
      )
   ) {
      throw new PackageLoadProtocolError(
         `a load-package-result has a refused that is not a refusal`,
      );
   }
   if (raw.inputs !== undefined) {
      if (!isRecord(raw.inputs)) {
         throw new PackageLoadProtocolError(
            `a load-package-result has inputs that are not an object`,
         );
      }
      if (raw.inputs.contract !== undefined) {
         try {
            decodeContract(raw.inputs.contract);
         } catch (error) {
            throw new PackageLoadProtocolError(
               `a load-package-result has an unreadable contract: ${(error as Error).message}`,
            );
         }
      }
   }
   for (const model of raw.models) decodeSerializedModel(model);
   return raw as unknown as LoadPackageResult;
}
