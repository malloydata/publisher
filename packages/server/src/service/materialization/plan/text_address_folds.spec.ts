// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `name=` table folds, grouped by the text address: sources whose texts
 * are one (the declaration's own name is not in its text, nor is `name=`,
 * which says where its table goes) share an address, and so one table, until
 * their `name=`s place them apart; then each folds its name into its text
 * address, so each is a table of its own. Sources whose texts differ are
 * apart already, whatever SQL they compile to, and fold nothing.
 */

import { afterAll, describe, expect, it } from "bun:test";
import {
   ROWS,
   textAddressPackages,
} from "../../../test_helpers/text_address_packages";
import { compilePackageBuildPlan } from "./build_plan_compile";

const packages = textAddressPackages();
afterAll(() => packages.cleanup());

async function planOf(model: string) {
   const compiled = await compilePackageBuildPlan(
      await packages.create({
         "m.malloy": `##! experimental { persistence }\n${model}`,
      }),
   );
   const byName = (field: Readonly<Record<string, unknown>> | undefined) =>
      Object.fromEntries(
         Object.entries(field ?? {}).map(([id, v]) => [id.split("@")[0], v]),
      );
   return {
      folds: byName(compiled.tableFolds),
      addresses: byName(compiled.addresses) as Record<string, string>,
      texts: byName(compiled.textAddresses) as Record<string, string>,
   };
}

const A = `source: a is ${ROWS} -> { select: id }`;
const B = `source: b is ${ROWS} -> { select: id }`;

describe("the name= folds, grouped by the text address", () => {
   it("share one address for one text with no name=: one table", async () => {
      const { folds, addresses } = await planOf(
         `#(materialize)\n${A}\n#(materialize)\n${B}\n`,
      );
      expect(folds).toEqual({});
      expect(addresses.a).toBe(addresses.b);
   });

   it("fold each name= into the address of one text placed apart", async () => {
      const { folds, addresses, texts } = await planOf(
         `#(materialize) name="t1"\n${A}\n#(materialize) name="t2"\n${B}\n`,
      );
      expect(folds).toEqual({ a: "t1", b: "t2" });
      expect(addresses.a).not.toBe(addresses.b);
      // The plan's address is the text address with the fold.
      expect(addresses.a).toBe(texts.a);
      expect(addresses.b).toBe(texts.b);
   });

   it("move only the source that names a table beside one that names none", async () => {
      const { folds, addresses } = await planOf(
         `#(materialize) name="t1"\n${A}\n#(materialize)\n${B}\n`,
      );
      expect(folds).toEqual({ a: "t1" });
      const plain = await planOf(
         `#(materialize)\n${A}\n#(materialize)\n${B}\n`,
      );
      expect(addresses.b).toBe(plain.addresses.b);
      expect(addresses.a).not.toBe(plain.addresses.a);
   });

   it("fold nothing for two texts of one SQL: they are apart already", async () => {
      const { folds, addresses } = await planOf(
         `#(materialize) name="t1"\n${A}\n#(materialize) name="t2"\nsource: b is ${ROWS} -> { select: id } extend { dimension: x is 1 }\n`,
      );
      expect(folds).toEqual({});
      expect(addresses.a).not.toBe(addresses.b);
   });

   it("keep a lone source's address whatever its name=", async () => {
      const named = await planOf(`#(materialize) name="t1"\n${A}\n`);
      const bare = await planOf(`#(materialize)\n${A}\n`);
      expect(named.folds).toEqual({});
      expect(named.addresses.a).toBe(bare.addresses.a);
   });
});
