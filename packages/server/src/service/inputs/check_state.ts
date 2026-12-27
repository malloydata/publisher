// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's last binding check found, as this server's store keeps it
 * (docs/inputs.md, §4, "Its last verdicts"): a load starts from it, so drift
 * already found refuses from the first answer. Only what this server's own
 * check found: a refusal a host's binding record set is the host's to send.
 */

import { canonicalJson, sha256Hex } from "../address/digest";
import { inputKey } from "../model/ir/column_reads";
import type { VersionContract } from "./contract";
import {
   ownRefusalOf,
   type InputCheckState,
   type InputVerdict,
} from "./verdict";

/** The state's format: any other is not read, and the next check writes this one. */
const FORMAT = 1;

/**
 * What of `contract` a check's findings depend on: each input and the types
 * its columns are held to. Not the native types a later load may add.
 */
export function contractIdentity(contract: VersionContract): string {
   return sha256Hex(
      canonicalJson(
         contract.inputs.map((i) => [
            i.connectionName,
            i.kind,
            i.handle,
            i.origin,
            i.columns.map((c) => [c.name, c.type]),
         ]),
      ),
   );
}

export function encodeCheckState(state: InputCheckState): string {
   return JSON.stringify({ format: FORMAT, ...state });
}

/** The state `text` holds, or undefined when this release cannot read it: the version is then unchecked. */
export function decodeCheckState(text: string): InputCheckState | undefined {
   let state: Partial<InputCheckState> & { format?: unknown };
   try {
      state = JSON.parse(text) as typeof state;
   } catch {
      return undefined;
   }
   if (
      state?.format !== FORMAT ||
      typeof state.checkedAt !== "string" ||
      !Array.isArray(state.findings) ||
      !(state.checked === undefined || Array.isArray(state.checked)) ||
      !(state.read === undefined || Array.isArray(state.read)) ||
      !(state.verdicts === undefined || Array.isArray(state.verdicts)) ||
      state.extracts === null ||
      typeof state.extracts !== "object"
   ) {
      return undefined;
   }
   const { checkedAt, contract, findings, checked, read, verdicts, extracts } =
      state;
   return {
      checkedAt,
      findings,
      extracts,
      ...(contract !== undefined ? { contract } : {}),
      ...(checked ? { checked } : {}),
      ...(read ? { read } : {}),
      ...(verdicts ? { verdicts } : {}),
   };
}

/** `verdicts` by handle key. */
export function verdictMap(
   verdicts: readonly InputVerdict[],
): Map<string, InputVerdict> {
   return new Map(
      verdicts.map((v) => [inputKey(v.connectionName, v.handle), v]),
   );
}

/**
 * `verdict` as this server's own check left it: a refusal only a host's
 * record set is the host's, so its handle is bound here.
 */
export function ownVerdictOf(verdict: InputVerdict): InputVerdict {
   const own = ownRefusalOf(verdict);
   if (own) return own;
   return verdict.verdict === "bound"
      ? verdict
      : {
           ...verdict,
           verdict: "bound",
           reason: "runtime-default",
           findings: [],
        };
}
