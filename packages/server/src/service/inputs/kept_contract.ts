// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The contract file that the store keeps for a version (`contract_file`), as
 * `GET …/contract` answers it.
 */

import type { KeptVersionContract } from "../../storage/DatabaseInterface";
import {
   type ContractForms,
   contractForms,
   decodeContractForms,
   type VersionContract,
} from "./contract";
import { hasCredential } from "./embedded_credential";
import { shownInput } from "./missing_inputs";

/** A version's contract, and where it came from. */
export interface HeldContract {
   origin: "host" | "captured";
   contract: VersionContract;
   /** The exact file, its hash and when it was captured, where the store has the file. */
   kept?: { file: string; hash: string; capturedAt: string };
}

/** `kept` as an answer: the file goes out as it is, never written again from what it says. */
export function heldContractOf(kept: KeptVersionContract): HeldContract {
   const { contract } = decodeContractForms(JSON.parse(kept.file));
   return {
      origin: kept.named ? "host" : "captured",
      contract,
      kept: {
         file: kept.file,
         hash: kept.hash,
         // A file that a host named says it itself.
         capturedAt: kept.capturedAt?.toISOString() ?? contract.capturedAt,
      },
   };
}

/**
 * Why `held` is not handed out, for the log. A host can name any file, so the
 * rule of the publish check is asked of the whole file before it goes out:
 * the input that breaks it, or no input where another text does. Undefined
 * when it is handed out.
 */
export function withheldFor(
   held: HeldContract,
): Partial<ReturnType<typeof shownInput>> | undefined {
   const { contract, kept } = held;
   const input = contract.inputs.find(refusesPublish);
   if (input) {
      const { connectionName, handle, kind } = input;
      return shownInput({
         connectionName,
         kind: kind === "table" ? "table" : "sql",
         asked: handle,
      });
   }
   return refusesPublish(contractForms(contract)) ||
      (kept !== undefined && refusesPublish(JSON.parse(kept.file)))
      ? {}
      : undefined;
}

/** `held` as an answer to its host, with what its file says; undefined when it is withheld. */
export function handedOut(held: HeldContract) {
   if (withheldFor(held)) return undefined;
   const { contract, kept } = held;
   const { schema } = kept
      ? (JSON.parse(kept.file) as ContractForms)
      : contractForms(contract);
   return { contract, ...contractForms(contract), schema };
}

/** Whether any text in `value`, keys included, is one that {@link hasCredential} finds. */
function refusesPublish(value: unknown): boolean {
   if (typeof value === "string") return hasCredential(value);
   if (value === null || typeof value !== "object") return false;
   return Object.entries(value).some(
      ([key, item]) => hasCredential(key) || refusesPublish(item),
   );
}
