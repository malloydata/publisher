// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   breakRefuses,
   contractRequired,
   type ContractStanding,
   type InputsPolicy,
} from "./policy";

const POLICIES: InputsPolicy[] = ["standalone", "host", "require"];
const STANDINGS: ContractStanding[] = ["named", "captured", "none"];

/** The policy and contract pairs, as `policy/contract`, that `holds` is true of. */
const where = (
   holds: (policy: InputsPolicy, contract: ContractStanding) => boolean,
) =>
   POLICIES.flatMap((policy) =>
      STANDINGS.filter((contract) => holds(policy, contract)).map(
         (contract) => `${policy}/${contract}`,
      ),
   );
const EVERYWHERE = where(() => true);

describe("a broken input", () => {
   const refused = (refuseOnDrift: boolean, hasAccessRule: boolean) =>
      where((policy, contract) =>
         breakRefuses({ policy, contract, refuseOnDrift, hasAccessRule }),
      );

   it("refuses what reads it, except where a host has not named the contract", () => {
      expect(refused(true, false)).toEqual(
         EVERYWHERE.filter(
            (at) => at !== "host/captured" && at !== "host/none",
         ),
      );
   });

   it("is only reported with refuseOnDrift off", () => {
      expect(refused(false, false)).toEqual([]);
   });

   it("always refuses a source with an access rule", () => {
      expect(refused(true, true)).toEqual(EVERYWHERE);
      expect(refused(false, true)).toEqual(EVERYWHERE);
   });
});

describe("a request that returns rows", () => {
   const refused = (hostOwned: boolean) =>
      where((policy, contract) =>
         contractRequired({ policy, contract, hostOwned }),
      );

   it("needs, under require, the contract that the version's host named", () => {
      expect(refused(true)).toEqual(["require/captured", "require/none"]);
   });

   it("needs, under require, any whole contract where no host owns the version", () => {
      expect(refused(false)).toEqual(["require/none"]);
   });
});
