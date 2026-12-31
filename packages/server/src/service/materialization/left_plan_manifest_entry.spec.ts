// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database manifest entry named after a source that has left the plan. A
 * content address does not include its source's name, so an entry can hold
 * a current source's table under a name the plan no longer has: a source
 * renamed with its SQL unchanged, or one of two sources sharing an address
 * deleted. The bind reads a database entry by its address whatever it
 * names, so the next auto-run carries the entry as it is, and a forced
 * refresh rebuilds it at the source's own address.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { contractFor } from "../../test_helpers/contract_fixture";
import {
   compiledWith,
   fakeSource,
} from "../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../test_helpers/settings_env";
import type { ManifestEntry } from "./domain/types";
import { deriveSelfInstructions } from "./run/run_instructions";

const ADDRESS = "aa11aa11aa11aa11aa11";

/** The base's table, recorded under `sourceName`. */
const entry = (sourceName: string): ManifestEntry =>
   ({
      sourceName,
      sourceEntityId: ADDRESS,
      connectionName: "duckdb",
      physicalTableName: "pa__m__deals__p0123abcd",
      schema: [{ name: "x", type: "INTEGER" }],
      contract: contractFor(),
   }) as unknown as ManifestEntry;

describe("a database manifest entry named after a source that left the plan", () => {
   let restore: () => void;
   beforeEach(() => {
      ({ restore } = installSettings({ env: {} }));
   });
   afterEach(() => restore());

   /** `#(materialize)` sources at ADDRESS, in this build order. */
   const compiled = (...names: string[]) =>
      compiledWith(
         Object.fromEntries(
            names.map((name) => [
               name,
               fakeSource({ name, sourceEntityId: ADDRESS }),
            ]),
         ),
         [names],
      );

   it("is carried as it is by the next auto-run", () => {
      // A run names its tables as a server's does: a readable name an
      // earlier run gave the address is kept, whichever source holds it.
      const prior = entry("deals");
      const r = deriveSelfInstructions(
         compiled("deals_base"),
         undefined,
         { [ADDRESS]: prior },
         undefined,
         { environmentName: "e1", packageName: "pa" },
      );
      expect(r.instructions).toEqual([]);
      expect(r.carried[ADDRESS]).toEqual(prior);
   });

   it("is rebuilt under the source's own address on a forced refresh", () => {
      const r = deriveSelfInstructions(
         compiled("deals_base"),
         undefined,
         { [ADDRESS]: entry("deals") },
         undefined,
         undefined,
         { forceRefresh: true },
      );
      expect(r.carried).toEqual({});
      expect(r.instructions.map((i) => i.sourceEntityId)).toEqual([ADDRESS]);
   });
});
