// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract a host names for a version (docs/inputs.md, §2): a
 * `contractLocation`, with the hash of the file it holds. The file is read
 * once: a version that has the contract of that hash reads nothing. The caller
 * reads it before it unloads or records anything, so one that fails here
 * leaves the version as it was.
 *
 * The failures are the request's: 424 `CONTRACT_UNREADABLE` when the location
 * or the hash is wrong, so only another bind helps, and 503
 * `CONTRACT_UNAVAILABLE` when the storage may answer later. Neither quotes
 * what the storage said, which goes to the log, nor a link's signature.
 */

import {
   ContractLocationNotAllowedError,
   ContractLocationUnreadableError,
   ContractUnavailableError,
} from "../../errors";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { redactLocation } from "../../redaction";
import { sha256Hex } from "../address/digest";
import {
   classifyFetchFailure,
   guardedFetch,
   httpsGet,
   type HttpsFetch,
   isGuardedHttpsManifest,
} from "../package_sources/https_fetch";
import {
   assertContractLocationAllowed,
   CONTRACT_MAX_BYTES,
   contractBytesAt,
   holdsNoFile,
   isOverSizeLimit,
   overSizeLimit,
   requestContractLocation,
} from "./contract_location";
import {
   type DecodedContract,
   decodeContractForms,
   MENDS_CONTRACT,
   unusableIn,
} from "./contract";

/** Where a request says a version's contract is. */
export interface NamedContract {
   location: string;
   /** The `sha256Hex` of the file's bytes. A signed link always has one. */
   hash?: string;
}

/** A named contract as read: the file's exact text, and what it says. */
export interface ReadContract extends DecodedContract {
   text: string;
   hash: string;
   /** The location to record: a link's without its query, which holds the signature. */
   recordedLocation: string;
}

/**
 * A request's `contractLocation` and `contractHash`: undefined when it names
 * no location. A signed link without a hash is refused
 * (424 `CONTRACT_LOCATION_NOT_ALLOWED`), since it can be read only once and
 * nothing else says what it held.
 */
export function requestNamedContract(
   location: unknown,
   hash: unknown,
): NamedContract | undefined {
   if (location === undefined) return undefined;
   const named = hash === undefined ? {} : { hash: String(hash) };
   if (typeof location === "string" && isGuardedHttpsManifest(location)) {
      if (hash === undefined) {
         throw new ContractLocationNotAllowedError(
            "`contractLocation` is an https:// link and no `contractHash` came with it: a link is read only with the hash of the file it holds.",
         );
      }
      return { location, ...named };
   }
   return { location: requestContractLocation(location)!, ...named };
}

/**
 * The contract that `named` names, or `held` when the version already has the
 * file with that hash (`heldHashes`): then nothing is read. Both have the
 * location to record.
 */
export async function readNamedContract(
   named: NamedContract,
   from: {
      heldHashes: readonly string[];
      storageRoot: string;
      roots: readonly string[];
      fetch?: HttpsFetch;
   },
): Promise<ReadContract | { held: true; recordedLocation: string }> {
   const { location, hash } = named;
   const link = isGuardedHttpsManifest(location);
   if (link) assertLinkAllowed(location, from.roots);
   const readable = link
      ? location
      : await assertContractLocationAllowed(location, from);
   const recordedLocation = link ? location.split(/[?#]/)[0] : location;
   if (hash !== undefined && from.heldHashes.includes(hash)) {
      return { held: true, recordedLocation };
   }
   const shown = redactLocation(location);
   const bytes = await bytesOf(shown, () =>
      link
         ? linkBytes(readable, from.roots, from.fetch ?? guardedFetch)
         : contractBytesAt(readable),
   );
   const found = sha256Hex(bytes);
   if (hash !== undefined && found !== hash) {
      throw new ContractLocationUnreadableError(
         `The file at ${shown} is not the contract that \`contractHash\` names: its hash is ${found}.${
            /^[0-9a-f]{64}$/.test(hash)
               ? ""
               : " `contractHash` is 64 lower-case hex digits, the sha256 of the file's bytes."
         }`,
         "hash_mismatch",
      );
   }
   return {
      ...decoded(bytes, shown),
      hash: found,
      recordedLocation,
   };
}

/** What `read` answers, or the request's own failure for why it did not. */
async function bytesOf(
   shown: string,
   read: () => Promise<Uint8Array>,
): Promise<Uint8Array> {
   try {
      return await read();
   } catch (error) {
      // A redirect to where no root is.
      if (error instanceof ContractLocationNotAllowedError) throw error;
      if (isOverSizeLimit(error)) {
         throw new ContractLocationUnreadableError(
            `The file at ${shown} is over the size limit for a contract, ${CONTRACT_MAX_BYTES} bytes.`,
            "format_unsupported",
         );
      }
      if (holdsNoFile(error) || classifyFetchFailure(error) === "refused") {
         throw new ContractLocationUnreadableError(
            `No contract could be read at ${shown}: nothing is there, or the storage refused the request. Name a location that holds the file.`,
            "not_found",
         );
      }
      logger.warn("Could not read a contract that a host names", {
         location: shown,
         code: errorCodeOf(error),
      });
      throw new ContractUnavailableError(
         `The contract at ${shown} could not be read now. Nothing was changed. Send the request again.`,
         "storage_unavailable",
      );
   }
}

function decoded(
   bytes: Uint8Array,
   shown: string,
): DecodedContract & { text: string } {
   try {
      const text = new TextDecoder("utf-8", {
         fatal: true,
         // Kept, so that the text has the hash of the bytes.
         ignoreBOM: true,
      }).decode(bytes);
      return { ...decodeContractForms(JSON.parse(text)), text };
   } catch (error) {
      const unusable = unusableIn(error);
      throw new ContractLocationUnreadableError(
         `The file at ${shown} is no contract that this release can read${unusable ? `: ${unusable}. ${MENDS_CONTRACT}` : "."}`,
         "format_unsupported",
      );
   }
}

/**
 * Refuse a link whose host and path are under no https:// root of
 * `contractLocationRoots`. The path is compared as it is sent, so one that a
 * server could read as another (an encoded separator or dot) is refused.
 */
function assertLinkAllowed(link: string, roots: readonly string[]): void {
   if (!linkIsUnder(link, roots)) {
      throw new ContractLocationNotAllowedError(
         "`contractLocation` is an https:// link that is under no https:// root of this server's contractLocationRoots.",
      );
   }
}

function linkIsUnder(link: string, roots: readonly string[]): boolean {
   const path = /^https:\/\/[^/?#\\]+(\/[^?#]*)/i.exec(link)?.[1];
   if (path === undefined || !URL.canParse(link)) return false;
   const url = new URL(link);
   if (
      url.username ||
      url.password ||
      url.pathname !== path ||
      /%2e|%2f|%5c|\/\//i.test(path)
   ) {
      return false;
   }
   return roots.some((root) => {
      if (!/^https:\/\//i.test(root) || !URL.canParse(root)) return false;
      const { host, pathname } = new URL(root);
      return (
         host === url.host && path.startsWith(pathname.replace(/\/*$/, "/"))
      );
   });
}

/** A link's file, read once: no second try, and each redirect held to the same roots. */
async function linkBytes(
   link: string,
   roots: readonly string[],
   fetch: HttpsFetch,
): Promise<Uint8Array> {
   const response = await httpsGet(
      link,
      "a contract",
      (url, init) => {
         assertLinkAllowed(url, roots);
         return fetch(url, init);
      },
      AbortSignal.timeout(LINK_TIMEOUT_MS),
   );
   const chunks: Uint8Array[] = [];
   let size = 0;
   const reader = response.body?.getReader();
   for (;;) {
      const chunk = (await reader?.read())?.value;
      if (!chunk) break;
      size += chunk.byteLength;
      if (size > CONTRACT_MAX_BYTES) {
         void reader?.cancel().catch(() => undefined);
         throw overSizeLimit(link);
      }
      chunks.push(chunk);
   }
   return Buffer.concat(chunks);
}

const LINK_TIMEOUT_MS = 30_000;
