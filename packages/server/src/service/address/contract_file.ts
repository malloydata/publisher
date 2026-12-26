// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { sha256Hex } from "./digest";

/**
 * A contract as a file: `{"schema": <the contract>}`, which a version's host
 * keeps and every release from 0.30.0 reads (`decodeContractForms`). Its hash is
 * of exactly these bytes, as is that of a file that a host wrote itself.
 *
 * `contract`: the contract's JSON, which goes in as it is.
 */
export function contractFileOf(contract: string): {
   file: string;
   hash: string;
} {
   const file = `{"schema":${contract}}`;
   return { file, hash: contractFileHash(file) };
}

/** The hash of a contract file, whoever wrote it. */
export const contractFileHash = (file: string): string => sha256Hex(file);
