// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's `contractLocation` (docs/inputs.md, §2): where a host keeps the
 * contract the version's capture returned, which a placement, bind or reload
 * names, so every replica checks against the same capture. It is read as a
 * build manifest's location is: a gs:// or s3:// URI, a file:// URL or an
 * absolute path, holding the `contract` a publish answered (both forms).
 */

import { BadRequestError } from "../../errors";
import * as fs from "fs";
import * as path from "path";
import { fileURLToPath } from "url";
import { readManifestBytes } from "../materialization";
import {
   ContractUnreadableError,
   decodeContractForms,
   type VersionContract,
} from "./contract";

/** What a `contractLocation` that is refused is told it may be. */
const CONTRACT_LOCATION_FORMS =
   "a gs:// or s3:// URI, a file:// URL or an absolute path to a contract a publish returned";

/** Whether `value` names a location this server reads, as a manifest's is. */
function isReadableLocation(value: string): boolean {
   if (/^(gs|s3):\/\/[^/]+\/./.test(value)) return true;
   if (value.startsWith("file://")) {
      try {
         return path.isAbsolute(fileURLToPath(value));
      } catch {
         return false;
      }
   }
   return !value.includes("://") && path.isAbsolute(value);
}

/**
 * `value` as a request's `contractLocation`: undefined when absent, else a
 * location this server can read, or a 400.
 */
export function requestContractLocation(value: unknown): string | undefined {
   if (value === undefined || value === null || value === "") return undefined;
   if (typeof value === "string" && isReadableLocation(value)) return value;
   throw new BadRequestError(
      `\`contractLocation\` must be ${CONTRACT_LOCATION_FORMS}.`,
   );
}

/** The bucket a gs:// or s3:// location names, with its scheme. */
function bucketOf(location: string): string | undefined {
   const m = /^(gs|s3):\/\/([^/]+)\//.exec(location);
   return m ? `${m[1]}://${m[2]}` : undefined;
}

/** A local location as an absolute path, or undefined for an object store. */
function localPath(location: string): string | undefined {
   if (location.startsWith("file://")) return fileURLToPath(location);
   return location.includes("://") ? undefined : location;
}

/** `p` with every symlink resolved, through its nearest existing ancestor. */
async function realPath(p: string): Promise<string> {
   const resolved = path.resolve(p);
   try {
      return await fs.promises.realpath(resolved);
   } catch {
      const parent = path.dirname(resolved);
      if (parent === resolved) return resolved;
      return path.join(await realPath(parent), path.basename(resolved));
   }
}

/** Whether `child` is `root` or inside it. */
function within(root: string, child: string): boolean {
   const rel = path.relative(root, child);
   return rel === "" || (!rel.startsWith("..") && !path.isAbsolute(rel));
}

/**
 * Refuse (400) a `contractLocation` outside where a version's files are
 * kept: it must be in the bucket of the version's build manifest, in that
 * manifest's own directory, or under this environment's package storage.
 * A `..` segment, and a symlink that leads out, are refused too.
 */
export async function assertContractLocationAllowed(
   location: string,
   allowed: { manifestLocation?: string; storageRoot: string },
): Promise<void> {
   const refuse = (why: string): never => {
      throw new BadRequestError(
         `\`contractLocation\` ${why}: it must be beside the version's build manifest (its bucket, or its directory) or under this server's package storage.`,
      );
   };
   if (location.split(/[\\/]/).includes("..")) refuse("may not contain ..");
   const bucket = bucketOf(location);
   if (bucket !== undefined) {
      if (
         allowed.manifestLocation === undefined ||
         bucketOf(allowed.manifestLocation) !== bucket
      ) {
         refuse("is in another bucket than the version's build manifest");
      }
      return;
   }
   const local = localPath(location);
   if (local === undefined) refuse("is not a location this server reads");
   const target = await realPath(local!);
   const roots = [allowed.storageRoot];
   const manifest = allowed.manifestLocation
      ? localPath(allowed.manifestLocation)
      : undefined;
   if (manifest !== undefined) roots.push(path.dirname(manifest));
   for (const root of roots) {
      if (within(await realPath(root), target)) return;
   }
   refuse("is outside where this version's files are kept");
}

/** The machine form of the contract at `location`; throws when it cannot be read or is not one. */
export async function readContractLocation(
   location: string,
): Promise<VersionContract> {
   let bytes: Uint8Array;
   let timer: ReturnType<typeof setTimeout> | undefined;
   try {
      bytes = await Promise.race([
         readManifestBytes(location),
         new Promise<never>((_, reject) => {
            timer = setTimeout(
               () =>
                  reject(
                     new Error(
                        `Timed out after ${CONTRACT_READ_TIMEOUT_MS}ms reading the contract at ${location}`,
                     ),
                  ),
               CONTRACT_READ_TIMEOUT_MS,
            );
         }),
      ]);
   } catch (error) {
      // Nothing at the location is the caller's to fix; anything else (a
      // timeout, the network, credentials) is the server's.
      if (isNotFound(error)) {
         throw new BadRequestError(`No contract at ${location}.`);
      }
      throw new Error(
         `Could not read the contract at ${location}: ${(error as Error).message}`,
         { cause: error },
      );
   } finally {
      if (timer) clearTimeout(timer);
   }
   if (bytes.byteLength > CONTRACT_MAX_BYTES) {
      throw new BadRequestError(
         `The contract at ${location} is ${bytes.byteLength} bytes, over the ${CONTRACT_MAX_BYTES}-byte limit.`,
      );
   }
   let text: string;
   try {
      text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
   } catch {
      throw new BadRequestError(
         `The contract at ${location} is unusable: it is not UTF-8 text`,
      );
   }
   try {
      return decodeContractForms(JSON.parse(text));
   } catch (error) {
      const why =
         error instanceof ContractUnreadableError
            ? error.message
            : "it is not JSON";
      throw new BadRequestError(
         `The contract at ${location} is unusable: ${why}`,
      );
   }
}

/** How long a contract read may take: as long as a build manifest's. */
const CONTRACT_READ_TIMEOUT_MS = 30_000;

/** The largest contract read; a contract is a few columns per table. */
const CONTRACT_MAX_BYTES = 64 * 1024 * 1024;

/** Whether `error` says nothing is at the location (a file, or an object store's object or bucket). */
function isNotFound(error: unknown): boolean {
   const e = error as {
      code?: unknown;
      name?: unknown;
      $metadata?: { httpStatusCode?: unknown };
   } | null;
   return (
      e?.code === "ENOENT" ||
      e?.code === "ENOTDIR" ||
      e?.code === 404 ||
      e?.name === "NoSuchKey" ||
      e?.name === "NoSuchBucket" ||
      e?.$metadata?.httpStatusCode === 404
   );
}
