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
   let text: string;
   try {
      text = new TextDecoder("utf-8", { fatal: true }).decode(
         await readManifestBytes(location),
      );
   } catch (error) {
      throw new Error(
         `Could not read the contract at ${location}: ${(error as Error).message}`,
         { cause: error },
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
