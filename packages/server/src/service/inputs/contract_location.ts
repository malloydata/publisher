// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version's `contractLocation` (docs/inputs.md, §2): where a host keeps the
 * contract the version's capture returned, which a placement, bind or reload
 * names, so every replica checks against the same capture. It is read as a
 * build manifest's location is: a gs:// or s3:// URI, an Azure Blob Storage
 * URL, a file:// URL or an absolute path, holding the `contract` a publish answered (both forms).
 */

import {
   BadRequestError,
   ContractLocationNotAllowedError,
   ContractLocationUnreadableError,
} from "../../errors";
import * as fs from "fs";
import * as path from "path";
import { fileURLToPath } from "url";
import {
   isAzureBlobObject,
   isAzureBlobURL,
   isAzureNotFound,
   parseAzureBlobLocation,
} from "../azure_blob";
import {
   LocationNotAFileError,
   LocationTooLargeError,
   readLocationBounded,
} from "../materialization";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { assertTestSeam } from "../../test_seam";
import {
   ContractFormatNewerError,
   ContractUnreadableError,
   decodeContractForms,
   type DecodedContract,
   type PackageLoadInputs,
} from "./contract";

/** What a `contractLocation` that is refused is told it may be. */
const CONTRACT_LOCATION_FORMS =
   "a gs:// or s3:// URI, an Azure Blob Storage URL (https://<account>.blob.core.windows.net/<container>/<path> or abfss://<container>@<account>.dfs.core.windows.net/<path>), a file:// URL or an absolute path to a contract a publish returned";

/** Whether `value` names a location this server reads, as a manifest's is. */
function isReadableLocation(value: string): boolean {
   if (/^(gs|s3):\/\/[^/]+\/./.test(value)) return true;
   if (isAzureBlobObject(value)) return true;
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

/**
 * The bucket an object-store location names, with its scheme: a gs:// or
 * s3:// bucket, or an Azure account's container.
 */
function bucketOf(location: string): string | undefined {
   const parts = objectParts(location);
   return parts ? `${parts.scheme}://${parts.bucket}` : undefined;
}

// eslint-disable-next-line no-control-regex
const CONTROL = /[\u0000-\u001f\u007f\u2028\u2029]/;

/**
 * Whether a file:// URL names a `.` or `..` segment, plain or
 * percent-encoded, which its parse would resolve away. A URL treats `\` as
 * `/`.
 */
export function hasDotSegment(url: string): boolean {
   return url
      .slice("file://".length)
      .split(/[?#]/)[0]
      .split(/[/\\]/)
      .some((s) => /^(\.|%2e){1,2}$/i.test(s));
}

/**
 * A local location as a path, or undefined for an object store. Throws for a
 * file:// URL that names no path on this platform (an encoded separator).
 */
function localPath(location: string): string | undefined {
   if (location.startsWith("file://")) return fileURLToPath(location);
   return location.includes("://") ? undefined : location;
}

/**
 * Why a local location, as a path on the platform `p` describes, is refused,
 * or undefined when it is not: it must be absolute, with no `..` or `.`
 * segment. Windows separates segments with `\` and `/` alike. Containment
 * under a root is checked after this, at the path's resolved form.
 */
export function localPathRefusal(
   local: string,
   p: path.PlatformPath = path,
): string | undefined {
   // A file:// URL's percent-encoding is decoded by now.
   if (CONTROL.test(local)) {
      return "contains a control or line-terminator character";
   }
   if (!p.isAbsolute(local)) return "is not an absolute path";
   const windows = p.sep === "\\";
   const segments = local.split(windows ? /[\\/]/ : "/");
   if (segments.some((s) => s === ".." || s === ".")) {
      return "may not contain . or .. segments";
   }
   // Windows drops a name's trailing dots and spaces, so `x.` opens `x` and
   // `.. ` or `...` can read as a parent.
   if (windows && segments.some((s) => /[. ]$/.test(s))) {
      return "may not hold a segment that ends in a dot or a space";
   }
   return undefined;
}

/** The configured roots that are local paths on the platform `p` describes. */
export function localRootsOf(
   roots: readonly string[],
   p: path.PlatformPath = path,
): string[] {
   return roots.filter((root) => !root.includes("://") && p.isAbsolute(root));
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

/**
 * Whether `child` is `root` or inside it. On Windows by whole segments and
 * matching case (the drive letter aside): path.win32.relative ignores case,
 * which would put `C:\Contracts\x` inside `C:\contracts` on a directory that
 * tells them apart. Both are realpath'd, so each holds its case on disk.
 */
export function within(
   root: string,
   child: string,
   p: path.PlatformPath = path,
): boolean {
   if (p.sep === "\\") {
      // Normalized, the drive letter upper-case, no trailing separator but
      // a drive root's own (`C:\`).
      const norm = (x: string) =>
         p
            .normalize(x)
            .replace(/^[a-z]:/, (d) => d.toUpperCase())
            .replace(/(?<!^[A-Z]:)\\+$/, "");
      const r = norm(root);
      const c = norm(child);
      return c === r || c.startsWith(r.endsWith("\\") ? r : `${r}\\`);
   }
   const rel = path.relative(root, child);
   // A parent segment, not any name that begins with two dots
   // (`..report.json` is inside `root`).
   const up = rel === ".." || rel.startsWith(`..${path.sep}`);
   return rel === "" || (!up && !path.isAbsolute(rel));
}

/**
 * An object-store location's parts: scheme, bucket and raw key. An Azure
 * location's bucket is `<account>/<container>`, the same for either form, so
 * a root written one way admits a location written the other; its key is the
 * path as written, empty segments kept.
 */
function objectParts(
   location: string,
): { scheme: string; bucket: string; key: string } | undefined {
   const m = /^(gs|s3):\/\/([^/]+)\/(.*)$/.exec(location);
   if (m) return { scheme: m[1], bucket: m[2], key: m[3] };
   if (!isAzureBlobURL(location)) return undefined;
   let parsed;
   try {
      parsed = parseAzureBlobLocation(location);
   } catch {
      return undefined;
   }
   const { account, container } = parsed;
   // The key starts after the host's `/`, and in the https form after the
   // container's too (the abfss form names the container before the host).
   const hostEnd = location.indexOf("/", location.indexOf("://") + 3);
   let keyStart = hostEnd < 0 ? -1 : hostEnd + 1;
   if (keyStart >= 0 && !location.startsWith("abfss://")) {
      const containerEnd = location.indexOf("/", keyStart);
      keyStart = containerEnd < 0 ? -1 : containerEnd + 1;
   }
   return {
      scheme: "azure",
      bucket: `${account}/${container}`,
      key: keyStart < 0 ? "" : location.slice(keyStart),
   };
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
 * Refuse (400 `CONTRACT_LOCATION_NOT_ALLOWED`) a `contractLocation` outside a root this server owns or was
 * configured with: its environment's package storage, and the
 * `contractLocationRoots` setting (gs://, s3:// and Azure prefixes and
 * absolute paths). A location a request names (a build manifest's included) is never
 * a root. A `..` or `.` segment is refused outright, as are percent-encoding
 * and a backslash in an object-store location, and a symlink that leads out
 * of a local root. A local path is the platform's own: on Windows
 * `C:\data\c.json` is absolute and a backslash separates segments. Returns
 * the location to read: a local one at its resolved path, so what was
 * checked is what is read.
 */
export async function assertContractLocationAllowed(
   location: string,
   allowed: { storageRoot: string; roots?: readonly string[] },
): Promise<string> {
   const refuse = (why: string): never => {
      throw new ContractLocationNotAllowedError(
         `\`contractLocation\` ${why}: it must be under this server's package storage or a configured contractLocationRoots root.`,
      );
   };
   if (CONTROL.test(location)) {
      refuse("contains a control or line-terminator character");
   }
   const roots = allowed.roots ?? [];
   if (bucketOf(location) !== undefined) {
      if (/[%\\]/.test(location)) refuse("may not hold % or \\");
      const segments = location.split("/");
      if (segments.some((s) => s === ".." || s === ".")) {
         refuse("may not contain . or .. segments");
      }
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
   // A file:// URL's dot segments, before its parse removes them.
   if (location.startsWith("file://") && hasDotSegment(location)) {
      refuse("may not contain . or .. segments");
   }
   let local: string | undefined;
   try {
      local = localPath(location);
   } catch {
      refuse("is not a path on this server");
   }
   if (local === undefined) refuse("is not a location this server reads");
   const why = localPathRefusal(local!);
   if (why !== undefined) refuse(why);
   const target = await realPath(local!);
   for (const root of [allowed.storageRoot, ...localRootsOf(roots)]) {
      if (within(await realPath(root), target)) return target;
   }
   return refuse("is outside where this server keeps versions' files");
}

/**
 * What a host's contract location held: the contract decoded input by input
 * (`skipped` names each input this release could not read, which compiles
 * live), or, for a contract in a later format than this release reads, why,
 * and the version compiles live, unchecked, with a warning (docs/inputs.md,
 * §2).
 */
export type LocationContract =
   | (DecodedContract & { undecodable?: undefined })
   | { undecodable: string; contract?: undefined };

/**
 * The contract at `location`. Throws {@link ContractLocationUnreadableError}
 * (400) when nothing usable is there: no object, one over the size limit,
 * bytes that are not UTF-8 JSON, JSON that is not a contract, or a contract
 * whose declared type the check cannot declare; and a plain error (500) for
 * a read that failed otherwise. A contract in a later format is answered,
 * never thrown (see {@link LocationContract}).
 */
export async function readContractLocation(
   location: string,
): Promise<LocationContract> {
   let bytes: Uint8Array;
   try {
      bytes = await readRetryingTransient(location);
   } catch (error) {
      if (error instanceof LocationTooLargeError) {
         throw new ContractLocationUnreadableError(
            `The contract at ${location} is over the ${CONTRACT_MAX_BYTES}-byte limit.`,
         );
      }
      // A directory (refused at its open on Windows, at its stat elsewhere)
      // or another non-file holds no contract: the caller's to fix.
      if (
         error instanceof LocationNotAFileError ||
         (error as { code?: unknown } | null)?.code === "EISDIR"
      ) {
         const directory =
            !(error instanceof LocationNotAFileError) || error.directory;
         throw new ContractLocationUnreadableError(
            `No contract at ${location}: it is ${directory ? "a directory" : "not a regular file"}.`,
         );
      }
      // Nothing at the location is the caller's to fix; anything else (a
      // timeout, the network, credentials) is the server's.
      if (isNotFound(error)) {
         throw new ContractLocationUnreadableError(
            `No contract at ${location}.`,
         );
      }
      throw new Error(
         `Could not read the contract at ${location}: ${(error as Error).message}`,
         { cause: error },
      );
   }
   let parsed: unknown;
   try {
      parsed = JSON.parse(
         new TextDecoder("utf-8", { fatal: true }).decode(bytes),
      );
   } catch {
      throw new ContractLocationUnreadableError(
         `The contract at ${location} is unusable: it is not UTF-8 JSON`,
      );
   }
   try {
      return decodeContractForms(parsed);
   } catch (error) {
      // A contract in a later format (a format change, a rollback across
      // one): the version compiles live and says so, on every worker alike,
      // never refused.
      if (error instanceof ContractFormatNewerError) {
         return {
            undecodable: `The contract at ${location} is unusable: ${error.message}`,
         };
      }
      // Anything else is no contract this server can use: JSON that is not
      // one, or one whose declared type the check cannot declare. The
      // decode's error rides along, so a later load can tell an unchecked
      // declared type from another unreadable contract.
      const why =
         error instanceof ContractUnreadableError
            ? error.message
            : "it is not a contract";
      throw Object.assign(
         new ContractLocationUnreadableError(
            `The contract at ${location} is unusable: ${why}`,
         ),
         { cause: error },
      );
   }
}

/**
 * What a load is told of a host's contract: the inputs that decoded, each
 * one left out named (it compiles live, with `load-contract-unreadable`),
 * or, for a contract in a later format, nothing to load with, and the
 * version compiles live, unchecked, with the same warning. Never a capture:
 * a worker never infers a host's contract.
 */
export function contractLoadInputs(read: LocationContract): PackageLoadInputs {
   if (read.contract !== undefined) {
      return {
         contract: read.contract,
         ...(read.skipped.length > 0 ? { skippedInputs: read.skipped } : {}),
      };
   }
   return { capture: false, unreadable: read.undecodable };
}

/**
 * The waits before a transient contract read is tried again: one per retry,
 * each jittered over its upper half so replicas placed together do not
 * retry in step.
 */
let retryDelaysMs: readonly number[] = [250, 1000];

/** Replace {@link retryDelaysMs}; undefined restores the default. */
export function setContractReadRetryDelaysForTests(
   delays: readonly number[] | undefined,
): void {
   assertTestSeam("setContractReadRetryDelaysForTests");
   retryDelaysMs = delays ?? [250, 1000];
}

/**
 * `location`'s bytes, a read that failed for now (a timeout, a network
 * error, an object store's 408, 429 or 5xx) tried again with backoff
 * (docs/inputs.md, §2). Every attempt shares one deadline,
 * {@link CONTRACT_READ_TIMEOUT_MS}, so a placement waits no longer than one
 * read could. Anything else (nothing there, over the size limit, a
 * permission denial) is thrown at once.
 */
async function readRetryingTransient(location: string): Promise<Uint8Array> {
   const deadline = Date.now() + CONTRACT_READ_TIMEOUT_MS;
   for (let attempt = 0; ; attempt++) {
      try {
         return await readLocationBounded(location, {
            maxBytes: CONTRACT_MAX_BYTES,
            timeoutMs: Math.max(1, deadline - Date.now()),
         });
      } catch (error) {
         const base = retryDelaysMs[attempt];
         const wait =
            base === undefined ? 0 : base / 2 + Math.random() * (base / 2);
         if (
            base === undefined ||
            !isTransientRead(error) ||
            Date.now() + wait >= deadline
         ) {
            throw error;
         }
         logger.warn("A contract read failed for now; it is read again", {
            attempt: attempt + 1,
            code: errorCodeOf(error),
         });
         await new Promise((resolve) => setTimeout(resolve, wait));
      }
   }
}

/** Network failures a read may clear by trying again. */
const TRANSIENT_NETWORK_CODES = new Set([
   "ECONNRESET",
   "ECONNREFUSED",
   "ETIMEDOUT",
   "EPIPE",
   "EAI_AGAIN",
   "ENETUNREACH",
   "EHOSTUNREACH",
   "UND_ERR_SOCKET",
   "UND_ERR_CONNECT_TIMEOUT",
   // @azure/core-rest-pipeline, when the request never got an answer
   "REQUEST_SEND_ERROR",
]);

/**
 * Whether a failed read may succeed if tried again: a timeout (the bounded
 * read's own, or the network's), a dropped or refused connection, or an
 * object store's 408, 429 or 5xx (GCS's numeric `code`, S3's
 * `$metadata.httpStatusCode` or `$retryable`, Azure's `statusCode`).
 */
export function isTransientRead(error: unknown): boolean {
   if (error instanceof LocationTooLargeError || isNotFound(error)) {
      return false;
   }
   const e = error as {
      code?: unknown;
      name?: unknown;
      message?: unknown;
      statusCode?: unknown;
      $retryable?: unknown;
      $metadata?: { httpStatusCode?: unknown };
   } | null;
   if (!e) return false;
   const status =
      typeof e.code === "number"
         ? e.code
         : (e.$metadata?.httpStatusCode ?? e.statusCode);
   if (typeof status === "number") {
      return status === 408 || status === 429 || status >= 500;
   }
   if (e.$retryable !== undefined) return true;
   if (typeof e.code === "string" && TRANSIENT_NETWORK_CODES.has(e.code)) {
      return true;
   }
   return (
      e.name === "TimeoutError" ||
      (typeof e.message === "string" &&
         /^Timed out after \d+ms reading /.test(e.message))
   );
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
      e?.$metadata?.httpStatusCode === 404 ||
      isAzureNotFound(error)
   );
}
