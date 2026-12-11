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
