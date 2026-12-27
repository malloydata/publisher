// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host-computed build manifest, fetched and split by tier
 * ({@link fetchManifestEntries}, {@link splitManifestEntries}): database
 * entries become the same-connection `tableName` substitution, `storage=`
 * entries are kept whole for their serve bindings. Read by environment.ts when
 * it binds a package's manifest, and by the manifest committer.
 *
 * Reads the manifest from a file, GCS, S3, Azure Blob Storage or https location; logs and skips an entry
 * that recorded a failed source or names no table. Never filters on freshness,
 * which the serve path does per query.
 */

import { boundNativeSchemaOf, boundSchemaOf } from "../stored_column_types";
import { TablePath } from "../../core/quoting";
import { GetObjectCommand, S3 } from "@aws-sdk/client-s3";
import { Storage } from "@google-cloud/storage";
import {
   azureBlobObjectStream,
   isAzureBlobURL,
   isAzureIdentityURL,
} from "../../package_sources/azure_blob";
import { constants as fsConstants } from "fs";
import * as fs from "fs/promises";
import { fileURLToPath } from "url";
import { components } from "../../../api";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import { redactLocation } from "../../../redaction";
import {
   classifyFetchFailure,
   guardedFetch,
   HttpFetchError,
   httpsGet,
   isNotFoundRead,
   transportCode,
} from "../../package_sources/https_fetch";
import {
   FreshnessManifest,
   ManifestEntry,
   entryDestination,
   type FetchedManifest,
   type ManifestPreread,
} from "../domain/types";
import { sha256Hex } from "../../address/digest";
import { isGeneration } from "../domain/generation";

export type { FetchedManifest, ManifestPreread };

type WireBuildManifest = components["schemas"]["BuildManifest"];

/**
 * A manifest location that holds no usable build manifest: nothing is there
 * (`not_found`), or what is there does not parse or is not a manifest
 * (`invalid`). The caller named it, so retrying unchanged fails the same way;
 * every other failure (a timeout, refused credentials, a network error) is
 * the server's to settle.
 */
export class ManifestUnusableError extends Error {
   constructor(
      readonly problem: "not_found" | "invalid",
      message: string,
      options?: { cause?: unknown },
   ) {
      super(message, options);
      this.name = "ManifestUnusableError";
   }
}

/**
 * Whether a read failed because nothing is at the location: a missing file
 * or directory, or an object store's 404 (no such object or bucket). An
 * object store that refuses access answers 403 even for a missing object
 * when the caller may not list the bucket, so a refusal is not read as one.
 */
export function isManifestNotFound(error: unknown): boolean {
   return isNotFoundRead(error);
}

const isJsonObject = (value: unknown): value is Record<string, unknown> =>
   typeof value === "object" && value !== null && !Array.isArray(value);

// Lazily created; both use the ambient credential chain, as the package
// downloader does.
let gcsClient: Storage | undefined;
let s3Client: S3 | undefined;

/**
 * The object `bucket`/`key` as a stream, through the client's own
 * authorized request with `signal`: aborting it stops the request and the
 * download, wherever it is. (`File.createReadStream` takes no signal, and
 * destroying it before its response arrives leaves the download running.)
 * A missing object throws with `code` 404, as the client's own errors do.
 */
async function gcsObjectStream(
   bucket: string,
   key: string,
   signal: AbortSignal,
): Promise<NodeJS.ReadableStream> {
   gcsClient ??= new Storage();
   const url =
      `${gcsClient.apiEndpoint}/storage/v1/b/${encodeURIComponent(bucket)}` +
      `/o/${encodeURIComponent(key)}?alt=media`;
   try {
      const res = await gcsClient.authClient.request<NodeJS.ReadableStream>({
         url,
         responseType: "stream",
         signal,
      });
      return res.data;
   } catch (error) {
      const status = (error as { response?: { status?: unknown } } | null)
         ?.response?.status;
      if (typeof status === "number" && error && typeof error === "object") {
         (error as { code?: unknown }).code = status;
      }
      throw error;
   }
}

function parseBucketUri(
   uri: string,
   scheme: "gs://" | "s3://",
): { bucket: string; key: string } {
   const rest = uri.slice(scheme.length);
   const slash = rest.indexOf("/");
   if (slash <= 0 || slash === rest.length - 1) {
      throw new Error(`Malformed manifest URI: ${redactLocation(uri)}`);
   }
   return { bucket: rest.slice(0, slash), key: rest.slice(slash + 1) };
}

/** The most an https build manifest may be: past it the read stops and the bind is refused. */
const MANIFEST_MAX_BYTES = 64 * 1024 * 1024;

/**
 * `chunks` gathered into one buffer, refused once they pass `maxBytes` by the
 * error `tooLarge` builds; leaving the loop stops the source.
 */
async function gatherBounded(
   chunks: AsyncIterable<Uint8Array | string>,
   maxBytes: number,
   tooLarge: () => Error,
): Promise<Uint8Array> {
   const parts: Uint8Array[] = [];
   let total = 0;
   for await (const chunk of chunks) {
      const bytes =
         typeof chunk === "string" ? Buffer.from(chunk) : (chunk as Uint8Array);
      total += bytes.byteLength;
      if (total > maxBytes) throw tooLarge();
      parts.push(bytes);
   }
   return Buffer.concat(parts);
}

/** `response`'s body, read to the end unless it passes `maxBytes`, which throws {@link LocationTooLargeError}. */
async function readBodyBounded(
   response: Response,
   uri: string,
   maxBytes: number,
): Promise<Uint8Array> {
   try {
      return await gatherBounded(
         response.body as unknown as AsyncIterable<Uint8Array>,
         maxBytes,
         () => new LocationTooLargeError(redactLocation(uri), maxBytes),
      );
   } catch (error) {
      if (error instanceof LocationTooLargeError) throw error;
      // A body that stalls or is cut surfaces here, outside httpsGet's mapping.
      // A transport failure, which the bind classifies (classifyFetchFailure).
      throw new HttpFetchError(
         `Could not download the build manifest from ${redactLocation(uri)}: ${transportCode(error)}`,
         undefined,
         transportCode(error),
      );
   }
}

/** The fetch an https manifest is read with, and its size limit; a test swaps them. */
export const MANIFEST_HTTPS_FOR_TESTS = {
   fetch: guardedFetch,
   maxBytes: MANIFEST_MAX_BYTES,
};

/**
 * Read the raw bytes of a manifest URI (gs://, s3://, an Azure Blob Storage
 * URL, https://, file://, or local path), as the object stores them: what the
 * digest covers. GCS's
 * `download()` decompresses an object stored with `Content-Encoding: gzip`,
 * so for one the digest covers the decompressed bytes. With `signal`, the
 * read stops when it aborts: the request and the download, not only the
 * wait for them (a GCS read then goes through the client's own authorized
 * request, which decompresses the same way).
 */
export async function readManifestBytes(
   uri: string,
   signal?: AbortSignal,
): Promise<Uint8Array> {
   if (uri.startsWith("gs://")) {
      const { bucket, key } = parseBucketUri(uri, "gs://");
      if (signal) {
         const stream = await gcsObjectStream(bucket, key, signal);
         const chunks: Uint8Array[] = [];
         for await (const chunk of stream as AsyncIterable<
            Uint8Array | string
         >) {
            chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
         }
         return Buffer.concat(chunks);
      }
      gcsClient ??= new Storage();
      const [contents] = await gcsClient.bucket(bucket).file(key).download();
      return contents;
   }
   if (uri.startsWith("s3://")) {
      const { bucket, key } = parseBucketUri(uri, "s3://");
      s3Client ??= new S3({ followRegionRedirects: true });
      const res = await s3Client.send(
         new GetObjectCommand({ Bucket: bucket, Key: key }),
         signal ? { abortSignal: signal } : {},
      );
      if (!res.Body) {
         throw new Error(
            `Empty S3 response for manifest URI: ${redactLocation(uri)}`,
         );
      }
      return res.Body.transformToByteArray();
   }
   // A SAS link has a query: it reads as the signed https URL it is, below.
   if (isAzureIdentityURL(uri)) {
      const chunks: Uint8Array[] = [];
      for await (const chunk of (await azureBlobObjectStream(
         uri,
         signal,
      )) as AsyncIterable<Uint8Array | string>) {
         chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
      }
      return Buffer.concat(chunks);
   }
   if (uri.startsWith("https://")) {
      const response = await httpsGet(
         uri,
         "the build manifest",
         MANIFEST_HTTPS_FOR_TESTS.fetch,
         signal,
      ).catch((error: unknown) => {
         // A location the URL parser rejects holds nothing to read.
         if ((error as { code?: unknown }).code === "ERR_INVALID_URL") {
            throw new ManifestUnusableError(
               "invalid",
               `The build manifest location ${redactLocation(uri)} is not a valid URL`,
               { cause: error },
            );
         }
         // The type stays: the bind classifies by status and code, and an HttpFetchError is a transport failure whatever its code.
         throw error;
      });
      if (!response.body) {
         throw new ManifestUnusableError(
            "invalid",
            `The build manifest at ${redactLocation(uri)} answered with no content`,
         );
      }
      return readBodyBounded(response, uri, MANIFEST_HTTPS_FOR_TESTS.maxBytes);
   }
   if (uri.startsWith("file://")) {
      return fs.readFile(fileURLToPath(uri), signal ? { signal } : {});
   }
   // Bare local path. The URI is operator config, not end-user input, and only
   // physicalTableName strings are extracted from the file, so CodeQL's
   // js/path-injection alert here is a false positive.
   return fs.readFile(uri, signal ? { signal } : {});
}

/**
 * How long a manifest fetch may take before it is given up and aborted. An
 * object-store read is cancelled; a local-file read blocked on a hung mount
 * cannot be (the runtime does not interrupt a read in progress), so it is
 * abandoned: its caller moves on, and one I/O thread stays held until the
 * operating system returns (docs/host-integration.md).
 */
export const MANIFEST_FETCH_TIMEOUT_MS = 15_000;

/** A manifest fetch that passed its deadline; its download was aborted. */
export class ManifestFetchTimeoutError extends Error {
   /** A transport code, so a bind classifies a timeout as unreachable (classifyFetchFailure). */
   readonly code = "ETIMEDOUT";
   constructor(uri: string, timeoutMs: number) {
      super(
         `Timed out after ${timeoutMs}ms fetching manifest ${redactLocation(uri)}`,
      );
      this.name = "ManifestFetchTimeoutError";
   }
}

/**
 * Whether a manifest fetch failed for a reason that passes on its own, so
 * fetching the same location again later can succeed: what
 * {@link classifyFetchFailure} reads as unreachable (a deadline, a 408, 429
 * or 5xx, a network or TLS failure). Never a {@link ManifestUnusableError}
 * (nothing at the location, or not a manifest), which the caller must fix, and
 * never a refusal (401, 403), which a retry meets again.
 */
export function isTransientManifestFetchError(error: unknown): boolean {
   return (
      !(error instanceof ManifestUnusableError) &&
      classifyFetchFailure(error) === "unreachable"
   );
}

/** Thrown when a bounded read passes its byte cap. */
export class LocationTooLargeError extends Error {
   constructor(uri: string, maxBytes: number) {
      super(`${redactLocation(uri)} is over the ${maxBytes}-byte limit`);
      this.name = "LocationTooLargeError";
   }
}

/** A local location that names something other than a regular file: a directory, a FIFO, a device. */
export class LocationNotAFileError extends Error {
   constructor(
      uri: string,
      readonly directory: boolean,
   ) {
      super(
         `${redactLocation(uri)} is ${directory ? "a directory, " : ""}not a regular file`,
      );
      this.name = "LocationNotAFileError";
   }
}

/**
 * Read `uri` (gs://, s3://, Azure, file://, or a local path) as `readManifestBytes`
 * does, streamed (it has no https branch: an https manifest is read by
 * `readManifestBytes` alone, through the guarded fetch): refused once it passes `maxBytes`, and refused after
 * `timeoutMs` whatever the read is waiting on, the request aborted and any
 * stream or file opened then or later closed. A local location must be a
 * regular file: it is opened without blocking (a FIFO with no writer would
 * otherwise hold the open) and without following a symlink at its last
 * segment (a caller resolves symlinks before it checks a path, so one there
 * now was put there after the check), and refused when it is anything else.
 */
export async function readLocationBounded(
   uri: string,
   bounds: { maxBytes: number; timeoutMs: number },
): Promise<Uint8Array> {
   const abort = new AbortController();
   // A transport code, so a read that timed out classifies as unreachable (classifyFetchFailure).
   const timedOut = () =>
      Object.assign(
         new Error(
            `Timed out after ${bounds.timeoutMs}ms reading ${redactLocation(uri)}`,
         ),
         { code: "ETIMEDOUT" },
      );
   let stream:
      | (NodeJS.ReadableStream & { destroy?: (e?: Error) => void })
      | undefined;
   let timer: ReturnType<typeof setTimeout> | undefined;
   const deadline = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
         abort.abort();
         stream?.destroy?.(timedOut());
         reject(timedOut());
      }, bounds.timeoutMs);
   });
   const read = async (): Promise<Uint8Array> => {
      if (uri.startsWith("gs://")) {
         const { bucket, key } = parseBucketUri(uri, "gs://");
         stream = await gcsObjectStream(bucket, key, abort.signal);
      } else if (uri.startsWith("s3://")) {
         const { bucket, key } = parseBucketUri(uri, "s3://");
         s3Client ??= new S3({ followRegionRedirects: true });
         const res = await s3Client.send(
            new GetObjectCommand({ Bucket: bucket, Key: key }),
            { abortSignal: abort.signal },
         );
         if (!res.Body)
            throw new Error(`Empty S3 response for ${redactLocation(uri)}`);
         stream = res.Body as NodeJS.ReadableStream;
      } else if (isAzureBlobURL(uri)) {
         stream = await azureBlobObjectStream(uri, abort.signal);
      } else {
         const local = uri.startsWith("file://") ? fileURLToPath(uri) : uri;
         const handle = await fs
            .open(
               local,
               fsConstants.O_RDONLY |
                  fsConstants.O_NONBLOCK |
                  (fsConstants.O_NOFOLLOW ?? 0),
            )
            .catch(async (error: unknown) => {
               // Some non-files refuse the open itself (a UNIX socket:
               // ENXIO on Linux, EOPNOTSUPP on macOS; a directory on
               // Windows; a symlink, ELOOP): told apart from a missing or
               // unreadable file by what is there, the link itself unread.
               const stat = await fs.lstat(local).catch(() => undefined);
               if (stat && !stat.isFile()) {
                  throw new LocationNotAFileError(uri, stat.isDirectory());
               }
               throw error;
            });
         try {
            const stat = await handle.stat();
            if (!stat.isFile()) {
               throw new LocationNotAFileError(uri, stat.isDirectory());
            }
         } catch (error) {
            await handle.close();
            throw error;
         }
         // Opened after the deadline: closed here, as nothing else will.
         if (abort.signal.aborted) {
            await handle.close();
            throw timedOut();
         }
         stream = handle.createReadStream();
      }
      // The deadline passed while the stream was being opened: the timer
      // had nothing to destroy, so it is destroyed here.
      if (abort.signal.aborted) {
         stream.destroy?.();
         throw timedOut();
      }
      try {
         return await gatherBounded(
            stream as AsyncIterable<Uint8Array | string>,
            bounds.maxBytes,
            () => new LocationTooLargeError(uri, bounds.maxBytes),
         );
      } catch (error) {
         if (error instanceof LocationTooLargeError) stream.destroy?.();
         throw error;
      }
   };
   const reading = read();
   // Once the deadline has answered, the read's own end is not awaited.
   reading.catch(() => {});
   try {
      return await Promise.race([reading, deadline]);
   } finally {
      clearTimeout(timer);
   }
}

/**
 * {@link readManifestBytes}, given up after `timeoutMs` with a
 * {@link ManifestFetchTimeoutError}: the download is aborted then, so a
 * blackholed store does not keep it running after the caller has moved on.
 */
async function readBytesWithin(
   uri: string,
   timeoutMs: number | undefined,
): Promise<Uint8Array> {
   if (timeoutMs === undefined) return readManifestBytes(uri);
   const abort = new AbortController();
   let timer: ReturnType<typeof setTimeout> | undefined;
   const deadline = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
         abort.abort();
         reject(new ManifestFetchTimeoutError(redactLocation(uri), timeoutMs));
      }, timeoutMs);
   });
   const reading = readManifestBytes(uri, abort.signal);
   // Once the deadline has answered, the aborted read's own end is not awaited.
   reading.catch(() => {});
   try {
      return await Promise.race([reading, deadline]);
   } finally {
      clearTimeout(timer);
   }
}

/**
 * Fetch and parse the host-computed build manifest at `uri`, split by tier
 * (see {@link splitManifestEntries}). Does not filter on freshness; the serve
 * path does that per query. Throws if the URI can't be read or parsed: a
 * {@link ManifestUnusableError} when nothing is there, or what is there is
 * not a JSON object whose `entries`, if any, is an object.
 */
export async function fetchManifestEntries(
   location: string,
   options: {
      /**
       * Give the fetch up after this long, aborting its download, with a
       * {@link ManifestFetchTimeoutError}. Unbounded when absent.
       */
      timeoutMs?: number;
   } = {},
): Promise<FetchedManifest> {
   // Named in every message and log: an https location can be a signed URL.
   const uri = redactLocation(location);
   let bytes: Uint8Array;
   try {
      bytes = await readBytesWithin(location, options.timeoutMs);
   } catch (err) {
      if (isManifestNotFound(err)) {
         const http = err instanceof HttpFetchError ? err.status : undefined;
         throw new ManifestUnusableError(
            "not_found",
            `No build manifest at ${uri}${http === undefined ? "" : ` (HTTP ${http})`}`,
            { cause: err },
         );
      }
      if (err instanceof LocationTooLargeError) {
         throw new ManifestUnusableError("invalid", err.message, {
            cause: err,
         });
      }
      if ((err as { code?: unknown } | null)?.code === "EISDIR") {
         throw new ManifestUnusableError(
            "invalid",
            `The build manifest location ${uri} is a directory, not a file`,
            { cause: err },
         );
      }
      throw err;
   }

   // Decoded strictly: bytes that are not UTF-8 would decode to other text
   // (U+FFFD), so the manifest bound would not be the bytes the digest
   // covers. A leading byte-order mark is dropped from the text, and stays
   // in the digest.
   let raw: string;
   try {
      raw = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(
         bytes,
      );
   } catch (err) {
      throw new ManifestUnusableError(
         "invalid",
         `The build manifest at ${uri} is not UTF-8 text`,
         { cause: err },
      );
   }
   if (raw.charCodeAt(0) === 0xfeff) raw = raw.slice(1);
   let parsed: unknown;
   try {
      parsed = JSON.parse(raw);
   } catch (err) {
      // The parser's text quotes the body, which can be an internal host's: never the answer, and the log carries its code (the cause keeps the text).
      logger.warn("A build manifest did not parse", {
         manifestLocation: uri,
         code: errorCodeOf(err),
      });
      throw new ManifestUnusableError(
         "invalid",
         `The build manifest at ${uri} is not a JSON manifest`,
         { cause: err },
      );
   }
   if (!isJsonObject(parsed)) {
      throw new ManifestUnusableError(
         "invalid",
         `The build manifest at ${uri} is not a JSON object`,
      );
   }
   const entries = (parsed as WireBuildManifest).entries;
   if (entries !== undefined && entries !== null && !isJsonObject(entries)) {
      throw new ManifestUnusableError(
         "invalid",
         `The build manifest at ${uri} has an "entries" that is not an object`,
      );
   }
   // A present name that is no string would reach the name check as a TypeError, a 500.
   for (const entry of Object.values(entries ?? {})) {
      const name = (entry as { physicalTableName?: unknown } | null)
         ?.physicalTableName;
      if (name !== undefined && name !== null && typeof name !== "string") {
         throw new ManifestUnusableError(
            "invalid",
            `The build manifest at ${uri} has an entry whose "physicalTableName" is not a string`,
         );
      }
   }
   // A window, fallback or max an entry carries is never read: the
   // declaration alone decides a table's freshness (domain/freshness.ts), so
   // a host that still sends one is neither refused nor obeyed.

   return {
      ...splitManifestEntries(entries ?? {}, uri),
      digest: sha256Hex(bytes),
      bytes: bytes.length,
   };
}

/**
 * Whether a table name a host or the run store supplies (a manifest entry,
 * a build instruction, a reference, a ledger entry) is one this server puts
 * in SQL, in whatever dialect its connection turns out to be: the one
 * predicate for the build route and the bind, so neither accepts a name the
 * other refuses. A quoted name has real writers: an author's own
 * `manifestLocation` manifest, whose entries no `name=` rule checks, and the
 * manifests of Publisher v0.0.229 to v0.2.4. The control plane never sends
 * one. See `TablePath.isUsable` (quoting.ts).
 */
export function isUsableTableName(name: string): boolean {
   return TablePath.isUsable(name);
}

/**
 * Split a manifest entry map by tier into {@link FetchedManifest}. A database
 * entry's wire `physicalTableName` becomes the runtime's `tableName`, keeping
 * its `dataAsOf` (the age the declarations' freshness is measured from) and
 * `connectionName` (for dialect-specific quoting). Pure; `source` labels the skip log, which
 * `quiet` leaves out for a split that only compares and binds nothing.
 */
export function splitManifestEntries(
   entries: Record<string, ManifestEntry>,
   source: string,
   { quiet = false }: { quiet?: boolean } = {},
): FetchedManifest {
   const tableNameManifest: FreshnessManifest = {};
   const extractEntries: Record<string, ManifestEntry> = {};
   const skippedEntries: string[] = [];
   const skippedReasons: Record<string, "no_table_name" | "unusable_name"> = {};
   for (const [sourceEntityId, entry] of Object.entries(entries)) {
      const physicalTableName = entry?.physicalTableName;
      if (!physicalTableName) {
         skippedEntries.push(sourceEntityId);
         skippedReasons[sourceEntityId] = "no_table_name";
         if (!quiet) {
            logger.warn("Manifest entry has no physicalTableName; skipping", {
               sourceName: source,
               sourceEntityId,
            });
         }
         continue;
      }
      // A name this server would not put in SQL (isUsableTableName): a
      // backslash or control character, quotes that do not form whole quoted
      // parts, or an empty part. A quoted name that parses (an author's own manifestLocation
      // manifest, or a legacy one) is kept.
      if (!isUsableTableName(physicalTableName)) {
         skippedEntries.push(sourceEntityId);
         skippedReasons[sourceEntityId] = "unusable_name";
         if (!quiet) {
            logger.warn(
               "Manifest entry names a table this server cannot read safely (a backslash or control character, quotes that do not parse, or an empty part); skipping, so its source answers live",
               { sourceName: source, sourceEntityId },
            );
         }
         continue;
      }
      if (entryDestination(entry)) {
         // A key check is read off the table's contract when it is bound
         // (package_materialization.ts), never off a record an entry carries.
         const { keyUniqueness: _unread, ...plain } = entry as ManifestEntry & {
            keyUniqueness?: unknown;
         };
         extractEntries[sourceEntityId] = plain;
         continue;
      }
      tableNameManifest[sourceEntityId] = {
         tableName: physicalTableName,
         connectionName: entry.connectionName,
         dataAsOf: entry.dataAsOf,
         ...boundSchemaOf(entry.schema),
         ...boundNativeSchemaOf(entry.nativeSchema),
         ...(entry.lateRows ? { lateRows: entry.lateRows } : {}),
         ...(entry.mergeKeyNotUnique
            ? { mergeKeyNotUnique: entry.mergeKeyNotUnique }
            : {}),
         // Every incremental entry's: which build of its table it describes
         // (`generation`, `seededGeneration`, `advances`), what an extension over it
         // compares with the build it last read (incremental_upstream.ts).
         ...(entry.ledger ? { ledger: entry.ledger } : {}),
         ...(entry.ledger && entry.upstreamSchemas
            ? { upstreamSchemas: entry.upstreamSchemas }
            : {}),
         ...(entry.builtFrom?.length ? { builtFrom: entry.builtFrom } : {}),
         ...(entry.contract !== undefined ? { contract: entry.contract } : {}),
         ...(entry.builtAt ? { builtAt: entry.builtAt } : {}),
         ...(isGeneration(entry.generation)
            ? { generation: entry.generation }
            : {}),
         ...(entry.builtAddress !== undefined
            ? { builtAddress: entry.builtAddress }
            : {}),
         ...(entry.addressScheme !== undefined
            ? { addressScheme: entry.addressScheme }
            : {}),
      };
   }
   return {
      tableNameManifest,
      extractEntries,
      ...(skippedEntries.length > 0 ? { skippedEntries, skippedReasons } : {}),
   };
}
