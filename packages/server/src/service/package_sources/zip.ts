// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import * as fs from "fs";
import * as path from "path";
import { Readable, Transform } from "stream";
import * as zlib from "zlib";
// ^2.10.0 is not affected by GHSA-gmq8-994r-jv83, which hit only 3.2.0.
import yauzl from "yauzl";
import {
   BadRequestError,
   PackageArchiveInvalidError,
   ArchiveTooLargeError,
   PayloadTooLargeError,
} from "../../errors";
import { errorCodeOf } from "../../error_code";
import { formatDuration, logger } from "../../logger";
import { assertSafeEnvironmentPath } from "../../path_safety";

/**
 * What an extract may write, whatever the scheme: a small archive can declare
 * far more than it weighs (a zip bomb), so the compressed-size cap on a
 * download does not bound the disk the extract fills.
 */
export interface ExtractLimits {
   maxBytes: number;
   maxEntries: number;
}

/** The most an archive download may write, whatever the scheme: past it the download stops and the install is refused. */
export const MAX_ARCHIVE_BYTES = 2 * 1024 ** 3;

export const EXTRACT_LIMITS: ExtractLimits = {
   // Four times the 2 GiB archive cap: room for a well-compressed package, not for a bomb.
   maxBytes: 8 * 1024 ** 3,
   maxEntries: 100_000,
};

/**
 * Run `download`, which writes the archive at `archivePath`, then extract it
 * as unzipEnvironment does, and remove the archive whether either succeeded
 * or failed: the extracted folder is all a publish uses, and an archive left
 * in `.staging/` would stay until the next restart sweeps it.
 */
export async function downloadAndUnzip(
   archivePath: string,
   download: () => Promise<void>,
   /** What a refusal names the archive as: its redacted location, never this server's path. */
   label?: string,
   /** Stops the extract, as it stops the download. */
   signal?: AbortSignal,
): Promise<string> {
   try {
      await download();
      return await unzipEnvironment(archivePath, label, signal);
   } finally {
      await fs.promises.rm(archivePath, { force: true }).catch((error) =>
         logger.warn("Could not remove a downloaded package archive", {
            archivePath,
            error,
         }),
      );
   }
}

/**
 * Write an object's body to `filePath` chunk by chunk, each write awaited,
 * so memory stays at one chunk and nothing waits on a stream's `drain`
 * (which Bun's `fs.WriteStream` can fail to emit). An error mid-transfer
 * (the network, the disk) cancels the body, closes the file and rejects the
 * download, rather than surfacing as an unhandled rejection.
 */
export async function writeBody(
   body: { transformToWebStream(): ReadableStream<Uint8Array> },
   filePath: string,
): Promise<void> {
   const reader = body.transformToWebStream().getReader();
   const out = await fs.promises.open(filePath, "w").catch(async (error) => {
      await reader.cancel(error).catch(() => undefined);
      throw error;
   });
   try {
      for (
         let chunk = await reader.read();
         !chunk.done;
         chunk = await reader.read()
      ) {
         await out.writeFile(chunk.value);
      }
   } catch (error) {
      await reader.cancel(error).catch(() => undefined);
      await out.close().catch(() => undefined);
      throw error;
   }
   await out.close();
}

/** `body` as it streams, failing with a 413 once it passes `maxBytes`, so an endless response stops at the cap; what an extract may then write is bounded by `EXTRACT_LIMITS`. */
export function capped(
   body: ReadableStream<Uint8Array>,
   named: string,
   maxBytes: number = MAX_ARCHIVE_BYTES,
): ReadableStream<Uint8Array> {
   let total = 0;
   return body.pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
         transform(chunk, controller) {
            total += chunk.byteLength;
            if (total > maxBytes) {
               controller.error(
                  new ArchiveTooLargeError(
                     `The package archive at ${named} is over the ${maxBytes}-byte limit (a fixed limit).`,
                  ),
               );
               return;
            }
            controller.enqueue(chunk);
         },
      }),
   );
}

/**
 * Extract a downloaded archive into a sibling directory named for it
 * (`<dir>/pkg.zip` -> `<dir>/pkg`), replacing whatever is there, and return
 * that directory. Only for an archive the server downloaded itself.
 */
export async function unzipEnvironment(
   absoluteEnvironmentPath: string,
   label?: string,
   signal?: AbortSignal,
) {
   assertSafeEnvironmentPath(absoluteEnvironmentPath);
   // Extracts to a sibling directory named for the archive. The check is in
   // the one shape CodeQL's js/path-injection accepts as a barrier (an
   // unconditional startsWith on the resolved value it later sinks).
   const archiveDir = path.resolve(path.dirname(absoluteEnvironmentPath));
   const unzippedEnvironmentPath = path.resolve(
      archiveDir,
      path.basename(absoluteEnvironmentPath, ".zip"),
   );
   if (!unzippedEnvironmentPath.startsWith(archiveDir + path.sep)) {
      throw new BadRequestError(
         `Refusing to unzip "${absoluteEnvironmentPath}": target escapes its directory`,
      );
   }
   await extractZipInto(absoluteEnvironmentPath, unzippedEnvironmentPath, {
      label,
      signal,
   });
   return unzippedEnvironmentPath;
}

/**
 * Extract `archivePath` into `targetDir`, replacing whatever is there.
 *
 * `targetDir` is removed first, so it must be a directory the server owns.
 * Never pass a path derived from an operator-supplied location: a sibling of
 * an operator's zip is the operator's directory, not ours.
 */
export async function extractZipInto(
   archivePath: string,
   targetDir: string,
   {
      limits = EXTRACT_LIMITS,
      label = path.basename(archivePath),
      signal,
   }: { limits?: ExtractLimits; label?: string; signal?: AbortSignal } = {},
) {
   signal?.throwIfAborted();
   const startedAt = Date.now();
   logger.info(`Detected zip file at "${archivePath}". Unzipping...`);
   await fs.promises.rm(targetDir, {
      recursive: true,
      force: true,
   });
   await fs.promises.mkdir(targetDir, { recursive: true });

   // Stream-extract off the main thread: a synchronous inflate of a large
   // archive blocks the event loop long enough to fail Kubernetes liveness
   // probes. The loop is this file's own over yauzl, whose size validation
   // reports an entry that outgrows its declared size in a way that can leave
   // the extract waiting for ever; the bytes written are counted here instead.
   const written = { entries: 0, declared: 0, bytes: 0 };
   let zipfile: yauzl.ZipFile | undefined;
   try {
      zipfile = await new Promise<yauzl.ZipFile>((resolve, reject) =>
         yauzl.open(
            archivePath,
            { lazyEntries: true, autoClose: false, validateEntrySizes: false },
            (error, opened) => (error ? reject(error) : resolve(opened)),
         ),
      );
      // Refused before anything is written: the entry count is known at open, and a pass over the central directory sums the declared sizes.
      if (zipfile.entryCount > limits.maxEntries) {
         throw tooManyEntries(label, limits);
      }
      await assertDeclaredWithin(archivePath, label, limits, signal);
      await extractEntries(
         zipfile,
         path.resolve(targetDir),
         label,
         limits,
         written,
         signal,
      );
   } catch (error) {
      // Leave no partial extract behind for a later load to pick up.
      await fs.promises.rm(targetDir, {
         recursive: true,
         force: true,
      });
      // A cancelled load's own reason, as the downloads pass it.
      if (signal?.aborted) throw signal.reason ?? error;
      throw archiveFailure(error, archivePath, label);
   } finally {
      zipfile?.close();
   }

   const mib = (written.bytes / (1024 * 1024)).toFixed(1);
   logger.info(
      `Unzipped "${archivePath}" -> "${targetDir}" ` +
         `(${written.entries} entries, ${mib} MiB uncompressed) in ` +
         `${formatDuration(Date.now() - startedAt)}`,
   );
}

// In a fresh extract folder only the archive's own layout (a file, then an entry under it) raises these.
const LAYOUT_ERRNOS = new Set(["EEXIST", "ENOTDIR", "EISDIR"]);

/**
 * What a failed extract answers: a refusal of this file's own, or a failure of
 * this disk (it carries a `syscall`, other than a layout errno), as raised; anything yauzl or the inflate
 * raised is an archive that is no zip or is corrupt, a 400. A failure of this
 * code itself (a TypeError, say) is none of those, and passes as a 500.
 */
function archiveFailure(
   error: unknown,
   archivePath: string,
   label: string,
): unknown {
   if (
      !(error instanceof Error) ||
      error instanceof BadRequestError ||
      error instanceof PayloadTooLargeError ||
      error instanceof TypeError ||
      ((error as NodeJS.ErrnoException).syscall !== undefined &&
         !LAYOUT_ERRNOS.has((error as NodeJS.ErrnoException).code ?? ""))
   ) {
      return error;
   }
   // The library's text and this server's path stay in the log and the cause.
   logger.warn(`Refused to unzip ${label}: not a readable zip archive`, {
      archivePath,
      code: errorCodeOf(error),
   });
   return new PackageArchiveInvalidError(
      `Refusing to unzip ${label}: it is not a readable zip archive`,
      { cause: error },
   );
}

const tooManyEntries = (label: string, limits: ExtractLimits) =>
   new ArchiveTooLargeError(
      `Refusing to unzip ${label}: it holds more than ${limits.maxEntries} entries (a fixed limit).`,
   );

const expandsTooFar = (label: string, limits: ExtractLimits) =>
   new ArchiveTooLargeError(
      `Refusing to unzip ${label}: it expands past ${limits.maxBytes} bytes (a fixed limit).`,
   );

/** Sums the sizes the central directory declares, refusing the archive that declares more than `limits` allow before any entry is written. */
async function assertDeclaredWithin(
   archivePath: string,
   label: string,
   limits: ExtractLimits,
   signal?: AbortSignal,
): Promise<void> {
   const scan = await new Promise<yauzl.ZipFile>((resolve, reject) =>
      yauzl.open(
         archivePath,
         { lazyEntries: true, autoClose: false, validateEntrySizes: false },
         (error, opened) => (error ? reject(error) : resolve(opened)),
      ),
   );
   try {
      await new Promise<void>((resolve, reject) => {
         let declared = 0;
         scan.on("error", reject);
         scan.on("end", () => resolve());
         scan.on("entry", (entry: yauzl.Entry) => {
            declared += entry.uncompressedSize ?? 0;
            if (declared > limits.maxBytes)
               reject(expandsTooFar(label, limits));
            else if (signal?.aborted) reject(signal.reason);
            else scan.readEntry();
         });
         scan.readEntry();
      });
   } finally {
      scan.close();
   }
}

/** Each entry of `zipfile` under `root`, one at a time, settling when the last is written or the first fails. */
function extractEntries(
   zipfile: yauzl.ZipFile,
   root: string,
   label: string,
   limits: ExtractLimits,
   written: { entries: number; declared: number; bytes: number },
   signal?: AbortSignal,
): Promise<void> {
   return new Promise<void>((resolve, reject) => {
      let settled = false;
      const settle = (error?: unknown) => {
         if (settled) return;
         settled = true;
         if (error === undefined) resolve();
         else reject(error);
      };
      zipfile.on("error", settle);
      zipfile.on("end", () => settle());
      zipfile.on("entry", (entry: yauzl.Entry) => {
         extractEntry(
            zipfile,
            entry,
            root,
            label,
            limits,
            written,
            signal,
         ).then(() => {
            if (!settled) zipfile.readEntry();
         }, settle);
      });
      zipfile.readEntry();
   });
}

/**
 * Whether an entry name would be written outside `root`, or cannot be written
 * at all. The server never writes outside `root`; yauzl refuses most such names
 * before an entry is emitted, so this is the guard behind it.
 */
export function escapesRoot(root: string, fileName: string): boolean {
   const target = path.resolve(root, fileName);
   return (
      path.isAbsolute(fileName) ||
      // fs refuses a NUL with a TypeError, which would answer 500.
      fileName.includes("\0") ||
      (target !== root && !target.startsWith(root + path.sep))
   );
}

async function extractEntry(
   zipfile: yauzl.ZipFile,
   entry: yauzl.Entry,
   root: string,
   label: string,
   limits: ExtractLimits,
   written: { entries: number; declared: number; bytes: number },
   signal?: AbortSignal,
): Promise<void> {
   signal?.throwIfAborted();
   if (escapesRoot(root, entry.fileName)) {
      throw new PackageArchiveInvalidError(
         `Refusing to unzip ${label}: entry "${entry.fileName}" is outside the package`,
      );
   }
   const target = path.resolve(root, entry.fileName);
   // A symlink entry is never written: its target would be followed by a later entry
   // (CVE-2026-19693, CVE-2026-56876, which extract-zip never fixed).
   const mode = (entry.externalFileAttributes >>> 16) & 0o177777;
   if ((mode & 0o170000) === 0o120000) {
      throw new PackageArchiveInvalidError(
         `Refusing to unzip ${label}: entry "${entry.fileName}" is a symbolic link`,
      );
   }
   written.entries += 1;
   written.declared += entry.uncompressedSize ?? 0;
   if (written.entries > limits.maxEntries) {
      throw tooManyEntries(label, limits);
   }
   // The declared sizes are the bound: an entry may not write more than it declares, below, so what is written never passes their sum.
   if (written.declared > limits.maxBytes) {
      throw expandsTooFar(label, limits);
   }
   // A directory is marked by its name, its unix mode, or (made by DOS) its attribute, as extract-zip read it.
   if (
      entry.fileName.endsWith("/") ||
      (mode & 0o170000) === 0o040000 ||
      (entry.versionMadeBy >>> 8 === 0 &&
         (entry.externalFileAttributes & 0x10) !== 0)
   ) {
      await fs.promises.mkdir(target, { recursive: true, mode: 0o755 });
      return;
   }
   await fs.promises.mkdir(path.dirname(target), { recursive: true });
   // Inflated here, not by yauzl: its inflate stream's overridden destroy swallows a zlib error, and the extract waits for ever.
   const deflated = entry.compressionMethod === 8;
   const raw = await new Promise<Readable>((resolve, reject) =>
      zipfile.openReadStream(
         entry,
         {
            decompress: deflated ? false : null,
            decrypt: null,
            start: null,
            end: null,
         },
         (error, stream) => (error ? reject(error) : resolve(stream)),
      ),
   );
   const inflate = deflated ? zlib.createInflateRaw() : undefined;
   const source: Readable = inflate ?? raw;
   let entryBytes = 0;
   const counted = new Transform({
      transform(chunk: Buffer, _encoding, done) {
         entryBytes += chunk.length;
         written.bytes += chunk.length;
         if (entryBytes > entry.uncompressedSize) {
            return done(
               new PackageArchiveInvalidError(
                  `Refusing to unzip ${label}: entry "${entry.fileName}" holds more bytes than it declares`,
               ),
            );
         }
         done(null, chunk);
      },
      flush(done) {
         done(
            entryBytes === entry.uncompressedSize
               ? null
               : new PackageArchiveInvalidError(
                    `Refusing to unzip ${label}: entry "${entry.fileName}" holds fewer bytes than it declares`,
                 ),
         );
      },
   });
   // The entry's own permission bits, never less than owner read and write.
   const out = fs.createWriteStream(target, {
      mode: (mode & 0o777 || 0o644) | 0o600,
   });
   // Not `pipeline`: it waits for the inflate stream to close, which a stream
   // destroyed mid-entry may never do, so an entry that fails would hang the extract.
   await new Promise<void>((resolve, reject) => {
      let finished = false;
      let failed = false;
      const fail = (error: unknown) => {
         // Rejected before the streams are destroyed: destroying a stored
         // entry's source (the zip file's own read stream) emits an error of
         // its own, which must not take the place of this one.
         if (failed) return;
         failed = true;
         reject(error);
         raw.destroy();
         source.destroy();
         counted.destroy();
         out.destroy();
      };
      const abort = () => fail(signal?.reason);
      source.on("error", fail);
      counted.on("error", fail);
      out.on("error", fail);
      out.on("finish", () => (finished = true));
      out.on("close", () => {
         signal?.removeEventListener("abort", abort);
         if (finished) resolve();
      });
      if (inflate) {
         raw.on("error", (error) => inflate.destroy(error));
         raw.pipe(inflate);
      }
      signal?.addEventListener("abort", abort, { once: true });
      // An abort that came during the awaits above.
      if (signal?.aborted) return abort();
      source.pipe(counted).pipe(out);
   });
}
