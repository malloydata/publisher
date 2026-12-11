// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { requestedVersionId } from "../service/versions/version_service";
import { requestContractLocation } from "../service/inputs/contract_location";
import {
   isManifestLocation,
   MANIFEST_LOCATION_FORMS,
} from "./manifest_location";
import { components } from "../api";
import { API_PREFIX } from "../constants";
import { BadRequestError, PackageNotFoundError } from "../errors";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../service/environment_ports";
import type { Package } from "../service/package";
import type { VersionService } from "../service/versions/version_service";
import type { Version } from "../storage/DatabaseInterface";
import { parseEnvironmentName } from "../service/identity";
import { assertEnvironmentWritable } from "../service/logs/builtin_environment";

type ApiPackageVersion = components["schemas"]["PackageVersion"];
type ApiPackage = components["schemas"]["Package"];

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
      const { versions, environment } = await this.service(environmentName);
      const listed = await versions.listVersions(packageName);
      // A package the server does not hold at all is a 404; one it holds with
      // no versions has none to list.
      if (
         listed.versions.length === 0 &&
         environment.getPackageStatus(packageName) === undefined
      ) {
         throw new PackageNotFoundError(
            `Package ${packageName} not found in environment ${environmentName}`,
         );
      }
      return listed.versions.map((v) =>
         toApiVersion(environmentName, v, listed.latest),
      );
   }

   async getVersion(
      environmentName: string,
      packageName: string,
      version: unknown,
   ): Promise<ApiPackageVersion> {
      const { versions } = await this.service(environmentName);
      const row = await versions.getVersion(packageName, version);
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
      const { versions } = await this.service(environmentName);
      const row = await versions.setArchived(packageName, version, archived);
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
      const { versions } = await this.service(environmentName);
      const deleted = await versions.deleteVersion(packageName, version);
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
      const location = request.legacyPatch
         ? legacyPatchLocation(body)
         : putLocation(body, request.json ?? true);
      // Where the version's host keeps its input contract (docs/inputs.md,
      // §2), read in place of a capture at the version's next load.
      const contractLocation = request.legacyPatch
         ? undefined
         : requestContractLocation(
              (body as Record<string, unknown> | null | undefined)
                 ?.contractLocation,
           );
      // Read and recorded before anything is bound: a location holding no
      // contract is refused and binds nothing, and the bind's load (a
      // version not loaded yet) reads the new location, not the old.
      const { versions, environment } = await this.service(environmentName);
      // A concrete version only: `latest` is refused by the bind below, and
      // must not record anything first.
      if (contractLocation && requestedVersionId(version) !== undefined) {
         const resolved = await versions.resolve(packageName, version);
         if (resolved) {
            await environment.readContractLocationFor(
               contractLocation,
               (location as string | null) ?? resolved.manifestPath,
            );
            await environment.recordVersionContractLocation(
               packageName,
               resolved,
               contractLocation,
               true,
            );
         }
      }
      const loaded: Package = await versions.setManifest(
         packageName,
         version,
         location as string | null,
      );
      return environment.describePackage(loaded);
   }

   async setLatest(
      environmentName: string,
      packageName: string,
      body: unknown,
   ): Promise<ApiPackageVersion> {
      await this.assertWritable(environmentName, "setting the latest version");
      const version = (body as { version?: unknown } | null)?.version;
      const { versions } = await this.service(environmentName);
      const row = await versions.setLatest(packageName, version);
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

   private async service(environmentName: string): Promise<{
      versions: VersionService<Package>;
      environment: Awaited<ReturnType<PackageLookup["getEnvironment"]>>;
   }> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const versions = environment.getVersionService();
      if (!versions) {
         throw new Error(
            `Environment ${environmentName} has no version registry`,
         );
      }
      return { versions, environment };
   }
}

function toApiVersion(
   environmentName: string,
   v: Version,
   latest: string | null,
): ApiPackageVersion {
   return {
      resource: `${API_PREFIX}/environments/${environmentName}/packages/${v.packageName}/versions/${encodeURIComponent(v.versionId)}`,
      packageName: v.packageName,
      id: v.versionId,
      latest: v.versionId === latest,
      archived: v.archived,
      archivedAt: v.archivedAt?.toISOString() ?? null,
      promotedAt: v.promotedAt?.toISOString() ?? null,
      demotedAt: v.demotedAt?.toISOString() ?? null,
      ...(v.description !== null ? { description: v.description } : {}),
      ...(v.sourceLocation !== null ? { location: v.sourceLocation } : {}),
      contentHash: v.contentHash,
      manifestLocation: v.manifestPath,
      gitCommitSha: v.gitCommitSha,
      gitRef: v.gitRef,
      createdAt: v.createdAt.toISOString(),
      updatedAt: v.updatedAt.toISOString(),
   };
}

/**
 * The location a native `PUT …/manifest` body names. Its only field is
 * `manifestLocation`, so any other key is refused (a typo such as
 * `manifestUri` must not read as a clear). A missing or null field clears the
 * binding: generated clients drop a null field from the JSON they send, so
 * `{}` is how they say null. A request not sent as JSON is refused, because
 * its body never reaches here and would otherwise read as `{}`.
 */
function putLocation(body: unknown, json: boolean): string | null {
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
      (key) => key !== "manifestLocation" && key !== "contractLocation",
   );
   if (unknownKeys.length > 0) {
      throw new BadRequestError(
         `Unknown field${unknownKeys.length > 1 ? "s" : ""} ` +
            `${unknownKeys.map((k) => `\`${k}\``).join(", ")}: the body takes ` +
            "only `manifestLocation` and `contractLocation`.",
      );
   }
   return checkedLocation(fields.manifestLocation ?? null, "(or absent) ");
}

/**
 * The location a legacy combined-name PATCH names. Its body is the old
 * package-update body, so only `manifestLocation` is read and the other
 * fields (including the `versionId` the legacy middleware adds) are ignored,
 * as before; the field must be present, string or null, as it always had to.
 */
function legacyPatchLocation(body: unknown): string | null {
   const fields = (
      body && typeof body === "object" && !Array.isArray(body) ? body : {}
   ) as Record<string, unknown>;
   if (!("manifestLocation" in fields)) {
      throw new BadRequestError(
         `\`manifestLocation\` must be ${MANIFEST_LOCATION_FORMS}, or null to serve live.`,
      );
   }
   return checkedLocation(fields.manifestLocation, "");
}

function checkedLocation(location: unknown, absentNote: string): string | null {
   if (location === null) return null;
   if (typeof location !== "string" || !isManifestLocation(location)) {
      throw new BadRequestError(
         `\`manifestLocation\` must be ${MANIFEST_LOCATION_FORMS}, or null ${absentNote}to serve live.`,
      );
   }
   return location;
}
