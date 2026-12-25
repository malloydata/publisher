// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `contractRowGuard`: what `version_contracts.written_for` holds (migration
 * 0041). 0.30.x changes `content_hash`, `contract` and `contract_location` of
 * a row and does not know the columns 0.31.0 added to it. So each write of
 * the row records this digest of the three as that write leaves them, in the
 * same statement, and a reader works it out again from the row: where it
 * differs, or is absent, the added columns were written for something else and
 * are ignored. It says nothing of `versions`: a reader compares
 * `content_hash` with that table's itself.
 *
 * Here while only specs use it. The first production code that writes
 * `written_for` moves it to service/address/, where every hash is made, and
 * lists it in docs/design/hashing.md.
 */

import { digest } from "../service/address/digest";

const CONTRACT_ROW_SCHEME = "publisher-contract-row/1";

/** The columns of a `version_contracts` row that 0.30.x writes. */
interface ContractRowBefore0310 {
   contentHash: string | null;
   contract: string | null;
   /** As stored, without a signature. */
   contractLocation: string | null;
}

/** The guard of `row`: 64 lowercase hex characters. */
export function contractRowGuard(row: ContractRowBefore0310): string {
   return digest([
      CONTRACT_ROW_SCHEME,
      row.contentHash,
      row.contract,
      row.contractLocation,
   ]);
}
