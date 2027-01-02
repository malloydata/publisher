// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { requestNamedContract } from "../service/inputs/named_contract";
import { parseBindingRecord } from "../service/inputs/binding_record";
import { contractForms } from "../service/inputs/contract";
import { withheldFor } from "../service/inputs/kept_contract";
import { missingInputsAnswer } from "../service/inputs/missing_inputs";
import { logger } from "../logger";
import {
   type ManifestRequest,
   versionManifestRequest,
   MANIFEST_LOCATION_FORMS,
} from "../service/versions/manifest_location";
import { components } from "../api";
import { withCompileReason } from "../model_compiles";
import {
   BadRequestError,
   ModelNotFoundError,
   PackageNotFoundError,
   PackageVersionError,
   VersionContractNotFoundError,
} from "../errors";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import type { Package } from "../service/package/package";
import type { VersionService } from "../service/versions/version_service";
import { toApiVersion } from "../storage/mappers/version";
import { parseEnvironmentName } from "../service/core/identity";
import { assertEnvironmentWritable } from "../service/logs/builtin_environment";

type ApiPackageVersion = components["schemas"]["PackageVersion"];
type ApiPackage = components["schemas"]["Package"];
type ApiVersionContract = components["schemas"]["StoredVersionContract"];

/** An environment and its version service. */
interface EnvironmentVersions {
   versions: VersionService<Package>;
   environment: Awaited<ReturnType<PackageLookup["getEnvironment"]>>;
}

/**
 * A version's inputs, with the generation of the binding record it has
 * applied (null when none has been applied here): a refusal or heal this
 * server reached itself is reported beside it, for its host to record.
 */
interface VersionInputs {
   inputs: NonNullable<ApiPackage["inputs"]>;
   appliedGeneration: number | null;
}

/**
 * A package's published versions and their lifecycle: list, get, archive and
 * unarchive, delete, manifest binding, and the `latest` pointer. The rules
 * live in the environment's VersionService; this is their HTTP shape.
 */
export class VersionController {
   constructor(
      private readonly environmentStore: PackageLookup & ConfigFreezeReader,
   ) {}

   async listVersions(
      environmentName: string,
      packageName: string,
   ): Promise<ApiPackageVersion[]> {
      const { versions, environment } = await this.service(
         environmentName,
         packageName,
      );
      const listed = await versions.listVersions(packageName);
      // A package the server does not hold at all is a 404; one it holds with
      // no versions has none to list.
      assertPackageHeld(
         environment,
         environmentName,
         packageName,
         listed.versions.length,
      );
      return listed.versions.map((v) =>
         toApiVersion(environmentName, v, listed.latest),
      );
   }

   async getVersion(
      environmentName: string,
      packageName: string,
      version: unknown,
   ): Promise<ApiPackageVersion> {
      const service = await this.service(environmentName, packageName);
      const { versions } = service;
      const row = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () => versions.getVersion(packageName, version),
      );
      return toApiVersion(
         environmentName,
         row,
         await versions.latestOf(packageName),
      );
   }

   async updateVersion(
      environmentName: string,
      packageName: string,
      version: unknown,
      body: unknown,
   ): Promise<ApiPackageVersion> {
      await this.assertWritable(
         environmentName,
         "archiving or restoring a version",
      );
      const archived = (body as { archived?: unknown } | null)?.archived;
      if (typeof archived !== "boolean") {
         throw new BadRequestError(
            "`archived` must be true (archive the version) or false (put it back in service).",
         );
      }
      const service = await this.service(environmentName, packageName);
      const { versions } = service;
      const row = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () =>
            withCompileReason("placement", () =>
               versions.setArchived(packageName, version, archived),
            ),
      );
      return toApiVersion(
         environmentName,
         row,
         await versions.latestOf(packageName),
      );
   }

   /**
    * Delete a version for good. Answers the version as it was. When it was
    * the package's only version the package went with it, and so do the
    * package's cached embeddings (dropped where the package is removed, so
    * also when a publish the delete waited for removes it).
    */
   async deleteVersion(
      environmentName: string,
      packageName: string,
      version: unknown,
   ): Promise<ApiPackageVersion> {
      await this.assertWritable(environmentName, "deleting a version");
      const service = await this.service(environmentName, packageName);
      const { versions } = service;
      const deleted = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () => versions.deleteVersion(packageName, version),
      );
      return toApiVersion(environmentName, deleted.version, null);
   }

   async setManifest(
      environmentName: string,
      packageName: string,
      version: unknown,
      body: unknown,
      request: {
         /** A legacy combined-name PATCH rewritten to this PUT. */
         legacyPatch?: boolean;
         /** Whether the request was sent as JSON. Absent: assumed JSON. */
         json?: boolean;
      } = {},
   ): Promise<ApiPackage> {
      await this.assertWritable(
         environmentName,
         "binding a version's manifest",
      );
      const manifest = request.legacyPatch
         ? legacyPatchLocation(body)
         : putLocation(body, request.json ?? true);
      // Where the version's host keeps its input contract (docs/inputs.md,
      // §2), read in place of a capture at the version's next load.
      const named = (body as Record<string, unknown> | null | undefined)
         ?.contractLocation;
      // The bind body's `contractLocation` is a non-empty string when given
      // (api-doc: a string, minLength 1, not nullable): an empty one or a
      // null is refused before anything is bound, never read as absent.
      if (!request.legacyPatch && (named === "" || named === null)) {
         throw new BadRequestError(
            "`contractLocation` must be a non-empty string; omit it to name none.",
         );
      }
      const contract = request.legacyPatch
         ? undefined
         : requestNamedContract(
              named,
              (body as Record<string, unknown> | null | undefined)
                 ?.contractHash,
           );
      // The version's binding record, with its generation (docs/inputs.md,
      // §3, I16): applied with the bind. Absent leaves the record as it is.
      const recorded = (body as Record<string, unknown> | null | undefined)
         ?.bindingRecord;
      const bindingRecord =
         request.legacyPatch || recorded === undefined
            ? undefined
            : parseBindingRecord(recorded, "`bindingRecord`");
      const service = await this.service(environmentName, packageName);
      const { versions, environment } = service;
      // Read and recorded under the version's write lock, before anything is
      // bound, and put back if the bind fails (VersionService.setManifest).
      const loaded: Package = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () =>
            withCompileReason("bind", () =>
               versions.setManifest(
                  packageName,
                  version,
                  manifest.location as string | null,
                  contract,
                  bindingRecord,
                  manifest.preread,
               ),
            ),
      );
      // A bind answers its host.
      return environment.describePackage(loaded, { forAuthor: true });
   }

   async setLatest(
      environmentName: string,
      packageName: string,
      body: unknown,
   ): Promise<ApiPackageVersion> {
      await this.assertWritable(environmentName, "setting the latest version");
      const version = (body as { version?: unknown } | null)?.version;
      const service = await this.service(environmentName, packageName);
      const { versions } = service;
      const row = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () =>
            withCompileReason("placement", () =>
               versions.setLatest(packageName, version),
            ),
      );
      return toApiVersion(environmentName, row, row.versionId);
   }

   private assertWritable(
      environmentName: string,
      action: string,
   ): Promise<void> {
      return assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         action,
      );
   }

   /**
    * A published version's inputs (docs/inputs.md, §7): one row per
    * `{connection, handle}` it reads, with what it resolved to, why, its
    * contract's origin, its verdict and the binding check's findings.
    */
   async getInputs(
      environmentName: string,
      packageName: string,
      version: unknown,
   ): Promise<VersionInputs> {
      const service = await this.service(environmentName, packageName);
      const { versions, environment } = service;
      return this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         async () => {
            const row = await versions.getVersion(packageName, version);
            const loaded = await versions.getLoaded(packageName, row.versionId);
            if (!loaded) {
               // Not PackageNotFoundError, which answers `PACKAGE_NOT_FOUND`: the package is held.
               throw new ModelNotFoundError(
                  `Version ${row.versionId} of package ${packageName} is not published here.`,
               );
            }
            return {
               inputs: loaded.loaded.inputsAnswer().inputs ?? [],
               appliedGeneration: environment.appliedGenerationOf(
                  packageName,
                  row.versionId,
               ),
            };
         },
      );
   }

   /**
    * The input contract this server holds for a published version (docs/
    * inputs.md, §2), in both forms, with its `origin`: `host` (read from the
    * location a host recorded) or `captured` (the version's own capture,
    * stored here). 404 when it holds none. Loads, compiles and writes
    * nothing: a version that is not loaded stays unloaded.
    *
    * Read holding the version's lock: a placement, a manifest bind and a
    * reload record a location they name under it before their remaining
    * checks, and put the previous one back under it when those fail, so a
    * location they have not committed is never answered. The row is read
    * again under it, so whether a host owns the version and the contract
    * stored for it come from one version: one deleted and published again
    * under its id while this waited is judged by its own row.
    */
   async getContract(
      environmentName: string,
      packageName: string,
      version: unknown,
   ): Promise<ApiVersionContract> {
      const service = await this.service(environmentName, packageName);
      const { versions, environment } = service;
      const { versionId } = await this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         () => versions.getVersion(packageName, version),
      );
      const { row, held } = await versions.withVersionLock(
         packageName,
         versionId,
         async () => {
            const row = await versions.getVersion(packageName, versionId);
            return {
               row,
               held: await environment.storedVersionContract(packageName, row),
            };
         },
      );
      if (!held) {
         // Not PackageNotFoundError, which answers `PACKAGE_NOT_FOUND`: the package is held.
         throw new VersionContractNotFoundError(
            `Version ${row.versionId} of package ${packageName} has no stored contract: no contractLocation that reads is recorded for its content, and this server stored no whole capture of it. A reload with strict=true reads now what it waits for, unless its host named a contract: send the right one as contractLocation, or publish a new version.`,
            missingInputsAnswer(
               environment.heldVersion(packageName, row.versionId) ?? {
                  missing: [],
               },
            ),
         );
      }
      const withheld = withheldFor(held);
      if (withheld) {
         logger.warn("The contract of a version is not handed out", {
            environmentName,
            packageName,
            versionId: row.versionId,
            ...withheld,
         });
         throw new VersionContractNotFoundError(
            `The contract of version ${row.versionId} of package ${packageName} cannot be handed out. Publish a new version.`,
            [],
         );
      }
      const { kept } = held;
      return {
         origin: held.origin,
         ...contractForms(held.contract),
         ...(kept
            ? {
                 contractFile: kept.file,
                 contractHash: kept.hash,
                 capturedAt: kept.capturedAt,
              }
            : {}),
      };
   }

   /**
    * A host's push of a version's binding record (docs/inputs.md, §3, I13):
    * `{generation, handles}`, each handle refused or bound again as a flag,
    * with no reload. A push no newer than the applied generation answers 409
    * `INPUTS_GENERATION_STALE` and applies nothing. Answers the version's
    * inputs as they now stand, with the generation applied. Publisher
    * authenticates no one: the gateway admits this route on the host's path
    * only (§3, "Who may rebind").
    */
   async putInputs(
      environmentName: string,
      packageName: string,
      version: unknown,
      body: unknown,
   ): Promise<VersionInputs> {
      await this.assertWritable(
         environmentName,
         "applying a version's binding record",
      );
      const record = parseBindingRecord(body);
      const service = await this.service(environmentName, packageName);
      const { versions, environment } = service;
      return this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         async () => {
            const row = await versions.getVersion(packageName, version);
            const loaded = await versions.getLoaded(packageName, row.versionId);
            if (!loaded) {
               // Not PackageNotFoundError, which answers `PACKAGE_NOT_FOUND`: the package is held.
               throw new ModelNotFoundError(
                  `Version ${row.versionId} of package ${packageName} is not published here.`,
               );
            }
            const served = await environment.pushBindingRecord(
               packageName,
               row.versionId,
               record,
               loaded.loaded,
               row,
            );
            return {
               inputs: served.inputsAnswer().inputs ?? [],
               appliedGeneration: environment.appliedGenerationOf(
                  packageName,
                  row.versionId,
               ),
            };
         },
      );
   }

   /**
    * Check a published version's inputs again (docs/inputs.md, §4, "On a
    * re-check"), with `mode: refused` (every input it reads, its refused
    * ones healing when they pass). Answers its inputs as they now stand.
    */
   async checkInputs(
      environmentName: string,
      packageName: string,
      version: unknown,
      body: unknown,
   ): Promise<VersionInputs> {
      const mode = (body as { mode?: unknown } | null | undefined)?.mode;
      if (mode !== "refused" && mode !== "gates") {
         throw new BadRequestError(
            "`mode` must be `refused` (check the version's inputs again) or `gates` (read the collations its gates compare).",
         );
      }
      if (mode === "gates") {
         throw new BadRequestError(
            "`mode: gates` is not available in this release: gate collations are read on each load.",
         );
      }
      const service = await this.service(environmentName, packageName);
      const { versions, environment } = service;
      return this.refusingMissingPackage(
         service,
         environmentName,
         packageName,
         async () => {
            const row = await versions.getVersion(packageName, version);
            const loaded = await environment.checkVersionInputs(
               packageName,
               row.versionId,
            );
            return {
               inputs: loaded.inputsAnswer().inputs ?? [],
               appliedGeneration: environment.appliedGenerationOf(
                  packageName,
                  row.versionId,
               ),
            };
         },
      );
   }

   /**
    * Runs a version operation. The version service knows only that no such
    * version exists, so a VERSION_NOT_FOUND for a package the server holds
    * nowhere is raised as PACKAGE_NOT_FOUND.
    */
   private async refusingMissingPackage<T>(
      { versions, environment }: EnvironmentVersions,
      environmentName: string,
      packageName: string,
      run: () => Promise<T>,
   ): Promise<T> {
      try {
         return await run();
      } catch (error) {
         if (
            error instanceof PackageVersionError &&
            error.reason === "VERSION_NOT_FOUND"
         ) {
            assertPackageHeld(
               environment,
               environmentName,
               packageName,
               (await versions.listVersions(packageName)).versions.length,
            );
         }
         throw error;
      }
   }

   /**
    * The environment's version rules, for a request naming `packageName`:
    * a name in another case than the package's own answers 404 naming it
    * (SD-A6).
    */
   private async service(
      environmentName: string,
      packageName: string,
   ): Promise<EnvironmentVersions> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      await environment.assertPackageSpelling(packageName);
      const versions = environment.getVersionService();
      if (!versions) {
         throw new Error(
            `Environment ${environmentName} has no version registry`,
         );
      }
      return { versions, environment };
   }
}

/** Throws PackageNotFoundError for a package with no version and no registration here. */
function assertPackageHeld(
   environment: EnvironmentVersions["environment"],
   environmentName: string,
   packageName: string,
   versionCount: number,
): void {
   if (
      versionCount === 0 &&
      environment.getPackageStatus(packageName) === undefined
   ) {
      throw new PackageNotFoundError(
         `Package ${packageName} not found in environment ${environmentName}`,
      );
   }
}

/**
 * The location a native `PUT …/manifest` body names. Its only field is
 * `manifestLocation`, so any other key is refused (a typo such as
 * `manifestUri` must not read as a clear). A missing or null field clears the
 * binding: generated clients drop a null field from the JSON they send, so
 * `{}` is how they say null. A request not sent as JSON is refused, because
 * its body never reaches here and would otherwise read as `{}`.
 */
function putLocation(body: unknown, json: boolean): ManifestRequest {
   if (!json) {
      throw new BadRequestError(
         'Send the body as `application/json`: `{"manifestLocation": "…"}` ' +
            "to bind, or `{}` (or a null `manifestLocation`) to serve live.",
      );
   }
   if (
      body !== undefined &&
      body !== null &&
      (typeof body !== "object" || Array.isArray(body))
   ) {
      throw new BadRequestError(
         "The body must be an object with an optional `manifestLocation`.",
      );
   }
   const fields = (body ?? {}) as Record<string, unknown>;
   const unknownKeys = Object.keys(fields).filter(
      (key) =>
         key !== "manifestLocation" &&
         key !== "contractLocation" &&
         // Taken from a host ahead of the release that checks it.
         key !== "contractHash" &&
         key !== "bindingRecord",
   );
   if (unknownKeys.length > 0) {
      throw new BadRequestError(
         `Unknown field${unknownKeys.length > 1 ? "s" : ""} ` +
            `${unknownKeys.map((k) => `\`${k}\``).join(", ")}: the body takes ` +
            "only `manifestLocation`, `contractLocation`, `contractHash` and `bindingRecord`.",
      );
   }
   return versionManifestRequest(fields.manifestLocation ?? null, {
      absentNote: "(or absent) ",
      emptyClears: false,
   });
}

/**
 * The location a legacy combined-name PATCH names. Its body is the old
 * package-update body, so only `manifestLocation` is read and the other
 * fields (including the `versionId` the legacy middleware adds) are ignored,
 * as before; the field must be present, string or null, as it always had to.
 */
function legacyPatchLocation(body: unknown): ManifestRequest {
   const fields = (
      body && typeof body === "object" && !Array.isArray(body) ? body : {}
   ) as Record<string, unknown>;
   if (!("manifestLocation" in fields)) {
      throw new BadRequestError(
         `\`manifestLocation\` must be ${MANIFEST_LOCATION_FORMS}, or null to serve live.`,
      );
   }
   return versionManifestRequest(fields.manifestLocation, {
      emptyClears: false,
   });
}
