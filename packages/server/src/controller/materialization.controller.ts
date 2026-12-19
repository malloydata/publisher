// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { parseFence } from "../service/materialization/domain/fence";
import { logger } from "../logger";
import type { components } from "../api";
import { BuildInstructionsInvalidError, PackageVersionError } from "../errors";
import { toApiRun, toApiTarget } from "../storage/mappers/run";
import {
   BuildInstruction,
   LedgerEntry,
   MalformedLedgerEntry,
   ManifestReference,
} from "../service/materialization/domain/types";
import { MaterializationService } from "../service/materialization/run/materialization_service";
import { VersionRef } from "../service/identity";
import { isUsableTableName } from "../service/materialization";
import { isGeneration } from "../service/materialization/domain/generation";
import { queryMetadataViolations } from "../service/query_metadata";
import {
   refuseBuiltinEnvironment,
   type WriteCheckHost,
} from "../service/logs/builtin_environment";

type RunContext = components["schemas"]["RunContext"];

const RUN_TRIGGERS = ["publish", "on_demand", "scheduler"] as const;

export class MaterializationController {
   constructor(
      private materializationService: MaterializationService,
      /** The environment store, for the built-in environment's refusal. A frozen config does not stop a build. */
      private readonly writeCheck: WriteCheckHost = {
         publisherConfigIsFrozen: false,
      },
   ) {}

   private refuseBuiltin(environmentName: string, action: string) {
      return refuseBuiltinEnvironment(this.writeCheck, environmentName, action);
   }

   async createMaterialization(
      environmentName: string,
      packageName: string,
      body: Record<string, unknown>,
   ) {
      await this.refuseBuiltin(environmentName, "starting a materialization");
      return toApiRun(
         await this.materializationService.createMaterialization(
            environmentName,
            packageName,
            this.validateCreateBody(body, { environmentName, packageName }),
         ),
      );
   }

   // Whitelist of client body fields. Never accept `trigger` here: only the
   // in-process scheduler (which calls the service directly) sets `scheduler`,
   // and accepting it would let an API caller forge a scheduled run.
   private validateCreateBody(
      body: Record<string, unknown>,
      context: { environmentName: string; packageName: string },
   ): {
      forceRefresh?: boolean;
      reseed?: boolean;
      sourceNames?: string[];
      buildInstructions?: BuildInstruction[];
      referenceManifest?: ManifestReference[];
      ledger?: LedgerEntry[];
      malformedLedger?: MalformedLedgerEntry[];
      runContext?: RunContext;
      versionId?: VersionRef;
      fence?: number;
   } {
      const result: {
         forceRefresh?: boolean;
         reseed?: boolean;
         sourceNames?: string[];
         buildInstructions?: BuildInstruction[];
         referenceManifest?: ManifestReference[];
         ledger?: LedgerEntry[];
         malformedLedger?: MalformedLedgerEntry[];
         runContext?: RunContext;
         versionId?: VersionRef;
         fence?: number;
      } = {};
      // The version to build. Its format, existence and archive state are
      // the service's to check, the way every read checks them; this only
      // refuses a value that is not text at all. Empty or null means latest.
      if (body.versionId !== undefined && body.versionId !== null) {
         if (typeof body.versionId !== "string") {
            throw new PackageVersionError(
               "VERSION_ID_INVALID",
               'versionId must be a string, such as "1.2.0".',
            );
         }
         if (body.versionId !== "") {
            result.versionId = VersionRef.parse(body.versionId);
         }
      }
      if (body.runContext !== undefined && body.runContext !== null) {
         result.runContext = this.validateRunContext(body.runContext);
      }
      if (
         body.buildInstructions !== undefined &&
         body.buildInstructions !== null
      ) {
         const parsed = this.validateBuildInstructions(
            body.buildInstructions,
            context,
         );
         result.buildInstructions = parsed.sources;
         if (parsed.referenceManifest !== undefined) {
            result.referenceManifest = parsed.referenceManifest;
         }
         if (parsed.ledger !== undefined) {
            result.ledger = parsed.ledger;
         }
         if (parsed.malformedLedger?.length) {
            result.malformedLedger = parsed.malformedLedger;
         }
         if (parsed.fence !== undefined) result.fence = parsed.fence;
      }
      if (body.forceRefresh !== undefined) {
         if (typeof body.forceRefresh !== "boolean") {
            throw new BuildInstructionsInvalidError(
               "forceRefresh must be a boolean",
            );
         }
         result.forceRefresh = body.forceRefresh;
      }
      // Full rebuild of the in-scope incremental sources. Separate from
      // forceRefresh, which only defeats skip-if-unchanged: conflating them
      // would make every scheduled fire (always forced) a full rebuild.
      if (body.reseed !== undefined) {
         if (typeof body.reseed !== "boolean") {
            throw new BuildInstructionsInvalidError("reseed must be a boolean");
         }
         result.reseed = body.reseed;
      }
      if (body.sourceNames !== undefined) {
         if (
            !Array.isArray(body.sourceNames) ||
            body.sourceNames.some((n) => typeof n !== "string")
         ) {
            throw new BuildInstructionsInvalidError(
               "sourceNames must be an array of strings",
            );
         }
         result.sourceNames = body.sourceNames as string[];
      }
      return result;
   }

   /**
    * Validate `runContext`, the caller's observability context for one run.
    * `trigger` is a closed enum so readers can group runs by how they started.
    * It only labels the run's statements (unlike the service-level `trigger`
    * refused above), so accepting `publish` from a caller forges nothing.
    */
   private validateRunContext(raw: unknown): RunContext {
      if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
         throw new BuildInstructionsInvalidError(
            "runContext must be an object",
         );
      }
      const obj = raw as Record<string, unknown>;
      const context: RunContext = {};
      if (obj.trigger !== undefined && obj.trigger !== null) {
         if (
            typeof obj.trigger !== "string" ||
            !RUN_TRIGGERS.includes(obj.trigger as (typeof RUN_TRIGGERS)[number])
         ) {
            throw new BuildInstructionsInvalidError(
               `runContext.trigger must be one of ${RUN_TRIGGERS.join(" | ")}`,
            );
         }
         context.trigger = obj.trigger as RunContext["trigger"];
      }
      if (obj.runId !== undefined && obj.runId !== null) {
         if (typeof obj.runId !== "string") {
            throw new BuildInstructionsInvalidError(
               "runContext.runId must be a string",
            );
         }
         // Held to the metadata contract: it becomes `run_id` on every
         // statement, and a rejected value would otherwise be silently
         // rewritten, leaving the caller an id it cannot join on.
         const violations = queryMetadataViolations({ run_id: obj.runId });
         if (violations.length > 0) {
            throw new BuildInstructionsInvalidError(
               `runContext.runId is attached to every statement as the run_id ` +
                  `property: ${violations.join("; ")}`,
            );
         }
         context.runId = obj.runId;
      }
      return context;
   }

   /**
    * Validate the orchestrated `buildInstructions` payload (BuildInstructions:
    * `{ sources: BuildInstruction[], referenceManifest?, ledger? }`) into the
    * parts the service consumes: the flattened instruction list, the optional
    * upstream reference manifest, and the caller's ledger.
    */
   private validateBuildInstructions(
      raw: unknown,
      context: { environmentName: string; packageName: string },
   ): {
      sources: BuildInstruction[];
      referenceManifest?: ManifestReference[];
      ledger?: LedgerEntry[];
      malformedLedger?: MalformedLedgerEntry[];
      fence?: number;
   } {
      if (typeof raw !== "object" || raw === null) {
         throw new BuildInstructionsInvalidError(
            "buildInstructions must be an object",
         );
      }
      const obj = raw as Record<string, unknown>;
      const sources = obj.sources;
      if (!Array.isArray(sources) || sources.length === 0) {
         throw new BuildInstructionsInvalidError(
            "buildInstructions requires a non-empty 'sources' array of BuildInstruction",
         );
      }
      const result: {
         sources: BuildInstruction[];
         referenceManifest?: ManifestReference[];
         ledger?: LedgerEntry[];
         malformedLedger?: MalformedLedgerEntry[];
         fence?: number;
      } = {
         sources: sources.map((instruction) =>
            this.validateInstruction(instruction),
         ),
      };
      // The host's epoch, opt-in: absent or null, the run is not
      // fenced and nothing about it changes.
      const fence = parseFence(obj.fence);
      if ("error" in fence)
         throw new BuildInstructionsInvalidError(fence.error);
      if (fence.fence !== undefined) result.fence = fence.fence;
      if (
         obj.referenceManifest !== undefined &&
         obj.referenceManifest !== null
      ) {
         if (!Array.isArray(obj.referenceManifest)) {
            throw new BuildInstructionsInvalidError(
               "buildInstructions.referenceManifest must be an array of ManifestReference",
            );
         }
         result.referenceManifest = obj.referenceManifest.map((ref) =>
            this.validateManifestReference(ref, context),
         );
      }
      // Removed, and refused by name so a caller learns it is gone. Null is
      // read as absent: Credible's clients drop null fields, so null and
      // absent must mean the same.
      if (obj.strictUpstreams !== undefined && obj.strictUpstreams !== null) {
         throw new BuildInstructionsInvalidError(
            "buildInstructions.strictUpstreams was removed: every build is " +
               "strict, so there is nothing for it to choose; omit it",
         );
      }
      if (obj.warehouseReach !== undefined && obj.warehouseReach !== null) {
         throw new BuildInstructionsInvalidError(
            "buildInstructions.warehouseReach was removed: every build is " +
               "strict, and none recomputes a stored upstream from the " +
               "warehouse, so there is nothing for it to choose",
         );
      }
      // Null is read as absent ("read the bound manifest"), not as an empty ledger:
      // the two mean opposite things, and a caller that means "I own the ledger
      // and it is empty" says so with `[]`.
      if (obj.ledger !== undefined && obj.ledger !== null) {
         if (!Array.isArray(obj.ledger)) {
            throw new BuildInstructionsInvalidError(
               "buildInstructions.ledger must be an array",
            );
         }
         // A malformed entry is dropped, so its source seeds: hosts courier
         // entries whole, and one corrupted entry must not wedge every build
         // of the package. A stale entry (a table not instructed, a moved
         // definition) is dropped the same way in validateInstructions; only
         // a duplicate, an error about the REQUEST, stays a 400.
         const ledger: LedgerEntry[] = [];
         const malformed: MalformedLedgerEntry[] = [];
         for (const entry of obj.ledger) {
            const checked = this.validateLedgerEntry(entry);
            if ("defect" in checked) {
               logger.warn(
                  "Dropped a malformed buildInstructions.ledger entry; its source seeds",
                  {
                     ...context,
                     table: checked.table,
                     defect: checked.defect,
                     reasonCode: "ledger_entry_malformed",
                  },
               );
               // Its source seeds under its own reason, told apart from a
               // source the caller sent no entry for.
               if (checked.table !== undefined) {
                  malformed.push({
                     physicalTableName: checked.table,
                     defect: checked.defect,
                  });
               }
               continue;
            }
            ledger.push(checked.entry);
         }
         result.ledger = ledger;
         if (malformed.length > 0) result.malformedLedger = malformed;
      }
      return result;
   }

   private validateManifestReference(
      raw: unknown,
      context: { environmentName: string; packageName: string },
   ): ManifestReference {
      if (typeof raw !== "object" || raw === null) {
         throw new BuildInstructionsInvalidError(
            "Each manifest reference must be an object",
         );
      }
      const ref = raw as Record<string, unknown>;
      for (const field of ["sourceEntityId", "physicalTableName"] as const) {
         if (typeof ref[field] !== "string") {
            throw new BuildInstructionsInvalidError(
               `Manifest reference is missing required string field '${field}'`,
            );
         }
      }
      assertUsableTableName(
         ref.physicalTableName as string,
         "Manifest reference",
      );
      return {
         sourceEntityId: ref.sourceEntityId as string,
         physicalTableName: ref.physicalTableName as string,
         // The upstream table's connection. Must be carried through so the seed
         // loop can dialect-quote the reference; an unquoted seed fails a
         // downstream build on a case-folding engine.
         ...(typeof ref.connectionName === "string"
            ? { connectionName: ref.connectionName }
            : {}),
         // Retired, and off the wire type: carried so the service refuses
         // an older host's reference into a storage destination by name
         // (a stored table lives only in its source's own connection),
         // never read as a warehouse table.
         ...(referenceDestination(ref.storageDestinationName) !== undefined
            ? {
                 storageDestinationName: referenceDestination(
                    ref.storageDestinationName,
                 ),
              }
            : {}),
         // An empty list is no types, as an absent one is.
         ...(ref.nativeSchema !== undefined &&
         validReferenceSchema(ref.nativeSchema).length > 0
            ? { nativeSchema: validReferenceSchema(ref.nativeSchema) }
            : {}),
         ...(ref.dataAsOf !== undefined
            ? { dataAsOf: referenceInstant(ref.dataAsOf, "dataAsOf") }
            : {}),
         ...(ref.builtAt !== undefined
            ? { builtAt: referenceInstant(ref.builtAt, "builtAt") }
            : {}),
         // The upstream entry's generation, carried with the reference: the
         // build a downstream's builtFrom and an extract's upstream name.
         // One that is not a generation is dropped, never refused.
         ...(isGeneration(ref.generation)
            ? { generation: ref.generation }
            : {}),
         // The address its table was built at: a reference filed under
         // another seeds nothing (`address_moved`, manifest_committer.ts).
         ...referenceBuiltAddress(
            ref.builtAddress,
            ref.sourceEntityId as string,
         ),
         // Carried unparsed, as a host stores it: a contract that does not
         // read is none (domain/column_contract.ts).
         ...(ref.contract !== undefined && ref.contract !== null
            ? { contract: ref.contract as ManifestReference["contract"] }
            : {}),
         // The upstream's ledger entry, for an incremental extension over it
         // (incremental_upstream.ts). Null reads as absent.
         ...this.validateReferenceLedger(ref, context),
      };
   }

   /**
    * A reference's `ledger`, checked as an echoed ledger entry is
    * ({@link validateLedgerEntry}) and held to the reference's own table and
    * source: the same `sourceEntityId`, so a host whose physical names are
    * stable across versions cannot carry the ledger of the parent's previous
    * definition. A malformed or mismatched one is dropped with a warning,
    * never a 400, as if absent: the extensions over that upstream read the
    * bound manifest's or this worker's entry instead, and reseed only when
    * neither proves which build they read over (incremental_upstream.ts).
    * Returned whole, keys this release does not know included.
    */
   private validateReferenceLedger(
      ref: Record<string, unknown>,
      context: { environmentName: string; packageName: string },
   ): { ledger?: LedgerEntry } {
      if (ref.ledger === undefined || ref.ledger === null) return {};
      const checked = this.validateLedgerEntry(ref.ledger);
      let defect: string;
      if ("defect" in checked) {
         defect = checked.defect;
      } else if (
         checked.entry.connectionName !== ref.connectionName ||
         checked.entry.physicalTableName !== ref.physicalTableName ||
         checked.entry.storageDestinationName !==
            referenceDestination(ref.storageDestinationName)
      ) {
         defect =
            "it names another table than the reference (connectionName, " +
            "physicalTableName, storageDestinationName)";
      } else if (checked.entry.sourceEntityId !== ref.sourceEntityId) {
         defect =
            "it names another source than the reference (sourceEntityId): " +
            "an entry from another definition of the upstream";
      } else {
         return { ledger: checked.entry };
      }
      logger.warn(
         "Dropped a referenceManifest entry's ledger; extensions over it fall back to the bound ledger",
         {
            ...context,
            table: ref.physicalTableName,
            defect,
            reasonCode: "reference_ledger_dropped",
         },
      );
      return {};
   }

   private validateInstruction(raw: unknown): BuildInstruction {
      if (typeof raw !== "object" || raw === null) {
         throw new BuildInstructionsInvalidError(
            "Each build instruction must be an object",
         );
      }
      const instruction = raw as Record<string, unknown>;
      const required = [
         "sourceEntityId",
         "materializedTableId",
         "physicalTableName",
      ] as const;
      for (const field of required) {
         if (typeof instruction[field] !== "string") {
            throw new BuildInstructionsInvalidError(
               `Build instruction is missing required string field '${field}'`,
            );
         }
      }
      assertUsableTableName(
         instruction.physicalTableName as string,
         "Build instruction",
      );
      // Absent means COPY, the only realization built (SNAPSHOT is refused
      // when the run reads its instructions).
      if (
         instruction.realization !== undefined &&
         instruction.realization !== "COPY" &&
         instruction.realization !== "SNAPSHOT"
      ) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'realization' must be COPY or SNAPSHOT",
         );
      }
      if (
         instruction.reseed !== undefined &&
         typeof instruction.reseed !== "boolean"
      ) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'reseed' must be a boolean",
         );
      }
      // Present means a destination: an empty or non-string one is refused,
      // never dropped, or a host's extract instruction would read as having
      // none and a stored table's would pass the create's check unseen.
      if (
         instruction.destination !== undefined &&
         (typeof instruction.destination !== "string" ||
            instruction.destination === "")
      ) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'destination' must be a non-empty string when present",
         );
      }
      return {
         sourceEntityId: instruction.sourceEntityId as string,
         sourceID:
            typeof instruction.sourceID === "string"
               ? instruction.sourceID
               : undefined,
         materializedTableId: instruction.materializedTableId as string,
         physicalTableName: instruction.physicalTableName as string,
         ...(instruction.realization !== undefined
            ? { realization: instruction.realization }
            : {}),
         // An extract's destination (`ExtractInstruction`). Carried so the
         // run's create holds it to the extract's plan, and refuses it on
         // any other instruction.
         ...(instruction.destination !== undefined
            ? { destination: instruction.destination as string }
            : {}),
         // Per-source full rebuild, OR-ed with the request-level `reseed`;
         // without it a host cannot rebuild one source without all of them.
         ...(typeof instruction.reseed === "boolean"
            ? { reseed: instruction.reseed }
            : {}),
         // The generation this build writes: an extract's, or a stored
         // table's, written back on its entry. Checked by the run's create
         // (domain/extract_instructions.ts), which reads
         // `extract.generation` as an extract's deprecated alias.
         // deprecation:extract-generation
         ...(instruction.generation !== undefined
            ? { generation: instruction.generation as number }
            : {}),
         // An extract's mode and starting entries (`ExtractInstruction`),
         // checked against the extract's plan by the run's create
         // (domain/extract_generation.ts).
         ...(instruction.extract !== undefined
            ? { extract: this.extractInstructionShape(instruction.extract) }
            : {}),
      };
   }

   /** An `ExtractInstruction`'s shape: an object, its entries objects; the rest is the create's check. */
   private extractInstructionShape(
      raw: unknown,
   ): NonNullable<BuildInstruction["extract"]> {
      const isObject = (v: unknown): v is Record<string, unknown> =>
         typeof v === "object" && v !== null && !Array.isArray(v);
      if (!isObject(raw)) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'extract' must be an object, as extract: {generation: <n>}",
         );
      }
      if (raw.base !== undefined && !isObject(raw.base)) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'extract.base' must be an object, as base: {generation: <n>, entry: {…}}",
         );
      }
      if (
         raw.upstreams !== undefined &&
         (!Array.isArray(raw.upstreams) || !raw.upstreams.every(isObject))
      ) {
         throw new BuildInstructionsInvalidError(
            "Build instruction 'extract.upstreams' must be a list of manifest entries",
         );
      }
      return raw as unknown as NonNullable<BuildInstruction["extract"]>;
   }

   /**
    * Check one `buildInstructions.ledger` entry's SHAPE only. Each echoes a
    * `ManifestEntry.ledger` the publisher reported; what it claims is checked
    * against the build plan by the service at create time.
    *
    * The entry is opaque to hosts and the publisher may add keys to it, so it
    * is returned whole: keys this release does not know pass through untouched.
    * A malformed entry is returned as its defect (and the table, when it names
    * one) for the caller to drop, not thrown.
    */
   private validateLedgerEntry(
      raw: unknown,
   ): { entry: LedgerEntry } | { defect: string; table?: string } {
      if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
         return { defect: "the entry is not an object" };
      }
      const entry = raw as Record<string, unknown>;
      const table =
         typeof entry.physicalTableName === "string"
            ? entry.physicalTableName
            : undefined;
      const malformed = (defect: string) => ({
         defect,
         ...(table !== undefined ? { table } : {}),
      });
      for (const field of [
         "connectionName",
         "physicalTableName",
         "coveredThrough",
         "coveredThroughType",
         "watermark",
         "sourceEntityId",
      ] as const) {
         if (typeof entry[field] !== "string" || entry[field] === "") {
            return malformed(`'${field}' must be a non-empty string`);
         }
      }
      try {
         assertUsableTableName(
            entry.physicalTableName as string,
            "Ledger entry",
         );
      } catch (err) {
         return malformed(err instanceof Error ? err.message : String(err));
      }
      if (entry.strategy !== "merge" && entry.strategy !== "range_replace") {
         return malformed("'strategy' must be 'merge' or 'range_replace'");
      }
      if (
         entry.mergeKeys !== undefined &&
         (!Array.isArray(entry.mergeKeys) ||
            entry.mergeKeys.some((k) => typeof k !== "string"))
      ) {
         return malformed("'mergeKeys' must be an array of strings");
      }
      // Absent and empty `mergeKeys` both mean a keyless (range-replace)
      // source; it stays as sent, like every other key. A retired
      // `storageDestinationName` is refused by the service, with a 400.
      return { entry: { ...entry } as LedgerEntry };
   }

   async stopMaterialization(
      environmentName: string,
      packageName: string,
      materializationId: string,
      versionId: VersionRef = VersionRef.LATEST,
   ) {
      await this.refuseBuiltin(environmentName, "stopping a materialization");
      return toApiRun(
         await this.materializationService.stopMaterialization(
            environmentName,
            packageName,
            materializationId,
            versionId,
         ),
      );
   }

   async listMaterializations(
      environmentName: string,
      packageName: string,
      options?: { limit?: number; offset?: number; versionId?: VersionRef },
   ) {
      return (
         await this.materializationService.listMaterializations(
            environmentName,
            packageName,
            options,
         )
      ).map(toApiRun);
   }

   async getMaterialization(
      environmentName: string,
      packageName: string,
      materializationId: string,
      versionId: VersionRef = VersionRef.LATEST,
   ) {
      const run = await this.materializationService.getMaterialization(
         environmentName,
         packageName,
         materializationId,
         versionId,
      );
      // Each table the run builds and how far its build got: read only for
      // a run this package and version answer for.
      const targets =
         await this.materializationService.getMaterializationTargets(run.id);
      const answer: ReturnType<typeof toApiRun> & {
         targets: ReturnType<typeof toApiTarget>[];
      } = Object.assign(toApiRun(run), { targets: targets.map(toApiTarget) });
      return answer;
   }

   /**
    * `drop-materialized-table`: drop one database-tier table a run of the
    * package built on one of its connections, when Publisher can prove it
    * is the package's and unused (MaterializationService.dropMaterializedTable).
    * Answers nothing: 204 whether the table was dropped or was already gone.
    */
   async dropMaterializedTable(
      environmentName: string,
      packageName: string,
      connectionName: string,
      tableName: string,
      options: { materializationId?: string; versionId?: VersionRef } = {},
   ): Promise<void> {
      await this.refuseBuiltin(
         environmentName,
         "dropping a materialized table",
      );
      await this.materializationService.dropMaterializedTable(
         environmentName,
         packageName,
         connectionName,
         tableName,
         options,
      );
   }

   /**
    * `drop-storage-materialized-table`: drop one table a run of the package
    * built in a storage destination, when Publisher can prove it is the
    * package's and unused (MaterializationService.dropStorageMaterializedTable).
    */
   async dropStorageMaterializedTable(
      environmentName: string,
      packageName: string,
      destinationName: string,
      tableName: string,
      options: { materializationId?: string; versionId?: VersionRef } = {},
   ): Promise<void> {
      await this.refuseBuiltin(
         environmentName,
         "dropping a materialized table",
      );
      await this.materializationService.dropStorageMaterializedTable(
         environmentName,
         packageName,
         destinationName,
         tableName,
         options,
      );
   }

   async deleteMaterialization(
      environmentName: string,
      packageName: string,
      materializationId: string,
      options: { versionId?: VersionRef } = {},
   ) {
      await this.refuseBuiltin(environmentName, "deleting a materialization");
      return this.materializationService.deleteMaterialization(
         environmentName,
         packageName,
         materializationId,
         options,
      );
   }
}

/**
 * Refuse a host-supplied table name this server would not put in SQL, the
 * same rule a bound manifest's names are held to (isUsableTableName), with
 * a 400 that names the field.
 */
function assertUsableTableName(name: string, what: string): void {
   if (!isUsableTableName(name)) {
      throw new BuildInstructionsInvalidError(
         `${what} 'physicalTableName' must be a table path with no empty part, no backslash or control character, and only whole quoted parts`,
      );
   }
}

/**
 * A reference's `nativeSchema`: the columns its upstream's build reported,
 * each a name and a type, both non-empty strings. Anything else is refused
 * (400), so a malformed list never reads as "no types recorded".
 */
function validReferenceSchema(raw: unknown): { name: string; type: string }[] {
   if (
      !Array.isArray(raw) ||
      !raw.every(
         (c) =>
            typeof c === "object" &&
            c !== null &&
            typeof (c as { name?: unknown }).name === "string" &&
            (c as { name: string }).name !== "" &&
            typeof (c as { type?: unknown }).type === "string" &&
            (c as { type: string }).type !== "",
      )
   ) {
      throw new BuildInstructionsInvalidError(
         "Manifest reference 'nativeSchema' must be an array of { name, type } objects with non-empty string fields",
      );
   }
   return raw.map((c: { name: string; type: string }) => ({
      name: c.name,
      type: c.type,
   }));
}

/**
 * A reference's instant (`dataAsOf`, `builtAt`): a string `Date` reads as
 * an instant, refused otherwise (400), so a malformed one never reads as
 * "of unknown age".
 */
function referenceInstant(raw: unknown, field: string): string {
   if (typeof raw !== "string" || Number.isNaN(Date.parse(raw))) {
      throw new BuildInstructionsInvalidError(
         `Manifest reference '${field}' must be a date-time string when present`,
      );
   }
   return raw;
}

/**
 * A reference's `builtAddress`: absent (null reads as absent), or a string
 * (refused otherwise, 400). Whether it is the reference's own address is the
 * service's check, which declines one that is not.
 */
function referenceBuiltAddress(
   raw: unknown,
   sourceEntityId: string,
): { builtAddress?: string } {
   if (raw === undefined || raw === null) return {};
   if (typeof raw !== "string") {
      throw new BuildInstructionsInvalidError(
         `Manifest reference for '${sourceEntityId}': 'builtAddress' must be a string when present`,
      );
   }
   return { builtAddress: raw };
}

/**
 * A reference's `storageDestinationName`: absent, or a non-empty string
 * (refused otherwise, 400). Whether it names a configured destination is
 * the service's check, which holds the environment.
 */
function referenceDestination(raw: unknown): string | undefined {
   if (raw === undefined) return undefined;
   if (typeof raw !== "string" || raw === "") {
      throw new BuildInstructionsInvalidError(
         "Manifest reference 'storageDestinationName' must be a non-empty string when present",
      );
   }
   return raw;
}
