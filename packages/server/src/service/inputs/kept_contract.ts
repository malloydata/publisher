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

/** `held` as an answer to its host, with what its file says. */
export function handedOut({ contract, kept }: HeldContract) {
   const { schema } = kept
      ? (JSON.parse(kept.file) as ContractForms)
      : contractForms(contract);
   return { contract, ...contractForms(contract), schema };
}
