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
import { LocationTooLargeError, readLocationBounded } from "../materialization";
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
 * `value` as a request's `contractLocation`: undefined only when absent, else
 * a location this server can read, or a 400. An empty string or a null is a
 * 400, never read as absent, on every carrier (the publish body, a reload's
 * query parameter, the manifest bind body): omit the field to name none.
 */
export function requestContractLocation(value: unknown): string | undefined {
   if (value === undefined) return undefined;
   if (value === null || value === "") {
      throw new BadRequestError(
         "`contractLocation` must be a non-empty string; omit it to name none.",
      );
   }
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
   // A parent segment, not any name that begins with two dots
   // (`..report.json` is inside `root`).
   const up = rel === ".." || rel.startsWith(`..${path.sep}`);
   return rel === "" || (!up && !path.isAbsolute(rel));
}

/** An object-store location's parts: scheme, bucket and raw key. */
function objectParts(
   location: string,
): { scheme: string; bucket: string; key: string } | undefined {
   const m = /^(gs|s3):\/\/([^/]+)\/(.*)$/.exec(location);
   if (!m) return undefined;
   return { scheme: m[1], bucket: m[2], key: m[3] };
}

/**
 * Whether `location` is in an object-store root: the same scheme and bucket,
 * and the location's key under the root's by whole segments (`gs://b/p`
 * admits `gs://b/p/x`, never `gs://b/p2/x` or `gs://b-x/p/x`). The key is
 * compared as it will be read, and the caller has refused one with an
 * empty segment, which would name another object than it seems to.
 */
function inObjectRoot(location: string, root: string): boolean {
   const l = objectParts(location);
   const r = objectParts(root);
   if (!l || !r || l.scheme !== r.scheme || l.bucket !== r.bucket) return false;
   const rootKey = r.key.replace(/\/+$/, "");
   return rootKey === "" || l.key.startsWith(`${rootKey}/`);
}

/**
 * Refuse (400) a `contractLocation` outside a root this server owns or was
 * configured with: its environment's package storage, and the
 * `contractLocationRoots` setting (gs://, s3:// prefixes and absolute
 * paths). A location a request names (a build manifest's included) is never
 * a root. A `..` or `.` segment, percent-encoding and a backslash are
 * refused outright, as is a symlink that leads out of a local root. Returns
 * the location to read: a local one at its resolved path, so what was
 * checked is what is read.
 */
export async function assertContractLocationAllowed(
   location: string,
   allowed: { storageRoot: string; roots?: readonly string[] },
): Promise<string> {
   const refuse = (why: string): never => {
      throw new BadRequestError(
         `\`contractLocation\` ${why}: it must be under this server's package storage or a configured contractLocationRoots root.`,
      );
   };
   // eslint-disable-next-line no-control-regex
   if (/[\u0000-\u001f\u007f\u2028\u2029]/.test(location)) {
      refuse("contains a control or line-terminator character");
   }
   if (/[%\\]/.test(location)) refuse("may not hold % or \\");
   const segments = location.split("/");
   if (segments.some((s) => s === ".." || s === ".")) {
      refuse("may not contain . or .. segments");
   }
   const roots = allowed.roots ?? [];
   if (bucketOf(location) !== undefined) {
      // The key after the bucket's `/`, as the read takes it: an empty
      // segment (`//`, a leading or trailing `/`) is refused.
      const key = objectParts(location)?.key;
      if (key === undefined || key.split("/").some((s) => s.length === 0)) {
         refuse("has an empty path segment");
      }
      if (!roots.some((root) => inObjectRoot(location, root))) {
         refuse("is in no configured object-store root");
      }
      return location;
   }
   const local = localPath(location);
   if (local === undefined) refuse("is not a location this server reads");
   const target = await realPath(local!);
   const localRoots = [
      allowed.storageRoot,
      ...roots.filter((root) => root.startsWith("/")),
   ];
   for (const root of localRoots) {
      if (within(await realPath(root), target)) return target;
   }
   return refuse("is outside where this server keeps versions' files");
}

/** The machine form of the contract at `location`; throws when it cannot be read or is not one. */
export async function readContractLocation(
   location: string,
): Promise<VersionContract> {
   let bytes: Uint8Array;
   try {
      bytes = await readLocationBounded(location, {
         maxBytes: CONTRACT_MAX_BYTES,
         timeoutMs: CONTRACT_READ_TIMEOUT_MS,
      });
   } catch (error) {
      if (error instanceof LocationTooLargeError) {
         throw new BadRequestError(
            `The contract at ${location} is over the ${CONTRACT_MAX_BYTES}-byte limit.`,
         );
      }
      // Nothing at the location is the caller's to fix; anything else (a
      // timeout, the network, credentials) is the server's.
      if (isNotFound(error)) {
         throw new BadRequestError(`No contract at ${location}.`);
      }
      throw new Error(
         `Could not read the contract at ${location}: ${(error as Error).message}`,
         { cause: error },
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
