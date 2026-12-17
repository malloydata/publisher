// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { S3 } from "@aws-sdk/client-s3";
import { Storage } from "@google-cloud/storage";
import * as path from "path";
import { simpleGit } from "simple-git";
import { BadRequestError } from "../../errors";
import { redactLocation } from "../../redaction";
import {
   type AzureBlobServiceFactory,
   defaultAzureBlobService,
   isAzureBlobURL,
   isAzureIdentityURL,
} from "../azure_blob";
import { readPackageManifest } from "../package_manifest";
import { AzureBlobPackageSource } from "./azure_source";
import { guardedFetch, type HttpsFetch } from "./https_fetch";
import { GcsPackageSource, isGCSURL } from "./gcs_source";
import { GitPackageSource, isGitHubURL } from "./git_source";
import { gitHubHost } from "./github_url";
import {
   HttpsArchivePackageSource,
   isHttpsArchiveURL,
} from "./https_archive_source";
import { isLocalPath, LocalPackageSource } from "./local_source";
import { isS3URL, S3PackageSource } from "./s3_source";
import { loggedLocation, type PackageSource } from "./types";

export {
   CloneProgressReporter,
   cloneProgressLabel,
   GIT_CLONE_OPTIONS,
   stripGitProgressNoise,
} from "./clone_progress";
export { isAzureBlobURL } from "../azure_blob";
export { isGCSURL } from "./gcs_source";
export {
   assertNoGitHubQuery,
   GitPackageSource,
   isGitHubURL,
} from "./git_source";
export { isHttpsArchiveURL } from "./https_archive_source";
export { gitHubTreeRef, parseGitHubUrl } from "./github_url";
export {
   isLocalPath,
   LocalPackageSource,
   resolvePackageLocation,
} from "./local_source";
export { isS3URL } from "./s3_source";
export type { PackageFetchOptions, PackageSource } from "./types";
export { extractZipInto, unzipEnvironment } from "./zip";

/** The clients the remote sources use; each defaults to the real one, built on first use. */
export interface PackageSourceClients {
   gcsClient?: Storage;
   s3Client?: S3;
   fetch?: HttpsFetch;
   /** Builds a storage account's Blob client from its endpoint URL. */
   azureBlobService?: AzureBlobServiceFactory;
   simpleGit?: typeof simpleGit;
}

/** A configured location's source, with what the load logs and 404 name. */
export interface SelectedPackageSource {
   source: PackageSource;
   /** The location as the source reads it (a local path resolved). */
   location: string;
   /** What failed, for the log line and the 404. */
   action: string;
   subject: string;
   starting: string;
}

/**
 * The package sources, selected by location scheme. Two selections, because
 * the two callers have always differed: a configured package
 * ({@link forConfiguredLocation}) resolves a relative local path and refuses
 * a location no source claims, while a publish ({@link fetchForPublish})
 * treats any `https://` or `git@` location, bar a non-GitHub `.zip`, as a
 * GitHub clone and only an absolute path as local.
 */
export class PackageSources {
   readonly git: GitPackageSource;
   readonly gcs: GcsPackageSource;
   readonly s3: S3PackageSource;
   readonly httpsArchive: HttpsArchivePackageSource;
   readonly azure: AzureBlobPackageSource;
   readonly local = new LocalPackageSource();

   constructor(
      clients: PackageSourceClients,
      /** Resolves a relative or `~/` local location to an absolute path. */
      private readonly resolveLocalPath: (location: string) => string,
   ) {
      let gcsClient = clients.gcsClient;
      let s3Client = clients.s3Client;
      this.git = new GitPackageSource(clients.simpleGit ?? simpleGit);
      this.httpsArchive = new HttpsArchivePackageSource(
         clients.fetch ?? guardedFetch,
      );
      this.gcs = new GcsPackageSource(() => (gcsClient ??= new Storage()));
      this.s3 = new S3PackageSource(
         () =>
            (s3Client ??= new S3({
               followRegionRedirects: true,
            })),
      );
      this.azure = new AzureBlobPackageSource(
         clients.azureBlobService ?? defaultAzureBlobService,
      );
   }

   /**
    * How to bring a configured `location` to `targetPath`, chosen by its
    * scheme: GCS, GitHub, S3, Azure Blob Storage, an https `.zip`, then an
    * absolute or relative local path.
    * Undefined for any other form.
    */
   forConfiguredLocation(
      location: string,
      targetPath: string,
   ): SelectedPackageSource | undefined {
      // `location` itself goes to the source; every log line and error names `named`, an object store's `logged`.
      const named = redactLocation(location);
      const logged = loggedLocation(location);

      if (isGCSURL(location)) {
         return {
            source: this.gcs,
            location,
            action: "download GCS directory",
            subject: logged,
            starting: `Downloading GCS directory from "${logged}" to "${targetPath}"`,
         };
      }

      if (isGitHubURL(location)) {
         return {
            source: this.git,
            location,
            action: "clone GitHub repository",
            subject: named,
            starting: `Cloning GitHub repository from "${named}" to "${targetPath}"`,
         };
      }

      if (isS3URL(location)) {
         return {
            source: this.s3,
            location,
            action: "download S3 directory",
            subject: logged,
            starting: `Downloading S3 directory from "${logged}" to "${targetPath}"`,
         };
      }

      if (isHttpsArchiveURL(location)) {
         return {
            source: this.httpsArchive,
            location,
            action: "download package archive",
            subject: named,
            starting: `Downloading package archive from "${named}" to "${targetPath}"`,
         };
      }

      if (isAzureBlobURL(location)) {
         return {
            source: this.azure,
            location,
            action: "download Azure archive",
            subject: named,
            starting: `Downloading Azure archive from "${named}" to "${targetPath}"`,
         };
      }

      if (isLocalPath(location)) {
         const packagePath: string = this.resolveLocalPath(location);
         return {
            source: this.local,
            location: packagePath,
            action: "mount local directory",
            subject: packagePath,
            starting: `Mounting local directory at "${packagePath}" to "${targetPath}"`,
         };
      }

      return undefined;
   }

   /**
    * Refuse a package tree fetched from a remote location whose publisher.json
    * names an https `manifestLocation`: the server would request it at every
    * load, so package content could aim it at an internal host. Only a request
    * to this server names an https manifest. A local directory is the
    * operator's own and is not checked.
    */
   async assertNamesNoHttpsManifest(treeRoot: string): Promise<void> {
      let read;
      try {
         // The one reader of publisher.json: confined to the tree, so a link to a device or a FIFO is never opened.
         read = await readPackageManifest(treeRoot);
      } catch {
         // No readable publisher.json: the load reports that.
         return;
      }
      if (!("manifest" in read)) return;
      const manifestLocation = read.manifest.manifestLocation;
      // The guarded-https forms only: an Azure blob URL is read as the server's own identity, as a gs:// one is.
      if (
         typeof manifestLocation === "string" &&
         /^\s*https:/i.test(manifestLocation) &&
         !isAzureIdentityURL(manifestLocation.trim())
      ) {
         throw new BadRequestError(
            "Refusing this package: its publisher.json names an https manifestLocation. Only a request to this server names one (the manifestLocation of a publish or a PATCH).",
         );
      }
   }

   /**
    * Fetch a published package location into `targetPath`: a GitHub URL, a
    * gs:// or s3:// prefix (or .zip), an Azure Blob Storage .zip (a SAS link is
    * a signed https .zip), a signed https .zip, or an absolute local directory
    * or .zip.
    * Callers pass a staging folder, so a long download holds no lock.
    */
   async fetchForPublish(
      environmentName: string,
      packageName: string,
      packageLocation: string,
      targetPath: string,
      signal?: AbortSignal,
   ): Promise<void> {
      const opts = { environmentName, packageName, ...(signal && { signal }) };
      // The schemes are case-insensitive, as a URL's are.
      const scheme = (name: string) =>
         packageLocation.slice(0, name.length).toLowerCase() === name;
      // Both before the Git branch, which takes any other https:// location.
      if (isHttpsArchiveURL(packageLocation)) {
         await this.httpsArchive.fetch(packageLocation, targetPath, {
            signal,
         });
      } else if (isAzureBlobURL(packageLocation)) {
         await this.azure.fetch(packageLocation, targetPath, opts);
      } else if (gitHubHost(packageLocation)) {
         // No progress context: a publish's clone is labeled by repo alone.
         await this.git.fetch(packageLocation, targetPath, { signal });
      } else if (scheme("gs://")) {
         await this.gcs.fetch(packageLocation, targetPath, opts);
      } else if (scheme("s3://")) {
         await this.s3.fetch(packageLocation, targetPath, opts);
      } else if (
         packageLocation.startsWith("/") ||
         path.isAbsolute(packageLocation)
      ) {
         // Absolute paths from the publisher.config could be placed outside of
         // /etc/publisher, so they are mounted in the right place.
         // `path.isAbsolute` is what catches a Windows drive-letter path
         // (`D:\pkgs\sales`), which no other branch claims either; without it
         // the install stages nothing and fails with a bare ENOENT rename.
         // Same pairing as isLocalPath.
         await this.local.fetch(packageLocation, targetPath, opts);
         return;
      } else {
         throw new BadRequestError(
            `Unsupported package location "${redactLocation(packageLocation)}": use an absolute path, a GitHub, gs://, s3://, Azure Blob Storage or https URL, or an https URL of a .zip.`,
         );
      }
      // A local directory is the operator's own; anything fetched is package content.
      await this.assertNamesNoHttpsManifest(targetPath);
   }
}
