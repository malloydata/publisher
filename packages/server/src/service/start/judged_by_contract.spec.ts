// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What each `inputs.policy` makes of a query over a broken input, by whose contract
 * the version that the server holds is judged by.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { ContractServer } from "../../test_helpers/contract_server";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { installSettings } from "../../test_helpers/settings_env";
import { sha256Hex } from "../address/digest";
import type { InputsPolicy } from "../inputs/policy";
import { withModel } from "../package/load_package";

const FILES = {
   "orders.malloy": `##! experimental.access_modifiers
source: orders is warehouse.table('orders') extend {
   measure: total is sum(amount)
}
#(authorize) true
source: ruled is warehouse.table('orders') extend {
   measure: total is sum(amount)
}
source: customers is warehouse.table('customers') extend {
   measure: people is count()
}`,
};
const KEY = ["pkg", "1.0.0"] as const;
const ANSWERS = { rows: ['{"total":60}'] };
const REFUSED = { refused: { name: "SourceRefusedError" } };
const NO_CONTRACT = { refused: { name: "ContractRequiredError" } };

let stand: HeldServer;
let server: ContractServer;
let restore = () => {};
beforeEach(async () => {
   stand = await heldServer();
   ({ server } = stand);
   await server.publish(FILES);
});
afterEach(async () => {
   restore();
   restore = () => {};
   await stand.close();
});

const under = (policy: InputsPolicy) => {
   ({ restore } = installSettings({
      env: {
         PUBLISHER_INPUTS_POLICY: policy,
         PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true",
      },
   }));
};
const versions = () => server.environment.getVersionService()!;
const kept = () => server.store.getWholeVersionContract!("env-1", ...KEY);
const ask = async (source: string, field = "total") =>
   withModel(await server.loaded(), "orders.malloy", (model) =>
      answerTo(model!, `run: ${source} -> ${field}`),
   );
/** A column has a type that a sum still takes, and that is not the contract's. */
const breakOrders = async () => {
   await server.warehouse.runSQL("ALTER TABLE orders ALTER amount TYPE DOUBLE");
   await server.environment.checkVersionInputs(...KEY);
};
const own = () => server.environment.markVersionHostOwned(...KEY);
/** As a host does: it stores the file that the server answers, and names it. */
const name = async (
   /** The table that the host's file lacks. */ lacks?: string,
) => {
   let { file } = (await kept())!;
   if (lacks !== undefined) {
      const forms = JSON.parse(file);
      forms.schema.inputs = forms.schema.inputs.filter(
         ({ handle }: { handle: string }) => handle !== lacks,
      );
      file = JSON.stringify(forms);
   }
   const row = await versions().getVersion(...KEY);
   const location = path.join(
      await versions().folderPath(row),
      "..",
      "hosts-contract.json",
   );
   fs.writeFileSync(location, file);
   const contract = { location, hash: sha256Hex(file) };
   await server.environment.reloadVersionInputs("pkg", row, { contract });
};
/** As a start does: what is held of the version comes from the store alone. */
const startAgain = () => {
   stand.held.release({
      environmentName: "e1",
      packageName: KEY[0],
      versionId: KEY[1],
   });
   unloadVersion(server.environment, ...KEY);
};

describe("standalone", () => {
   it("refuses a break against the contract that the server captured", async () => {
      under("standalone");
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await breakOrders();
      expect(await ask("orders")).toMatchObject(REFUSED);
      expect(await ask("ruled")).toMatchObject(REFUSED);
      expect(await ask("customers", "people")).toMatchObject({
         rows: ['{"people":2}'],
      });
   });
});

describe("host", () => {
   beforeEach(() => under("host"));

   it("only reports a break against the server's own contract, but of a source with an access rule", async () => {
      await own();
      await breakOrders();
      expect(await ask("orders")).toMatchObject(ANSWERS);
      expect(await ask("ruled")).toMatchObject(REFUSED);
      expect(
         (await server.loaded()).getInputFindings().map(({ code }) => code),
      ).toContain("load-type-field-mismatch");
   });

   it("refuses a break once the host has named that contract, also after a start", async () => {
      await own();
      await breakOrders();
      await name();
      expect(await kept()).toMatchObject({ named: true });
      expect(await ask("orders")).toMatchObject(REFUSED);
      startAgain();
      expect(await ask("orders")).toMatchObject(REFUSED);
   });

   it("refuses a break of a version that was named before it broke", async () => {
      await name();
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await breakOrders();
      expect(await ask("orders")).toMatchObject(REFUSED);
   });

   it("only reports a break while the server had to complete the host's file", async () => {
      await name("customers");
      expect(await kept()).toMatchObject({ named: false });
      await breakOrders();
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await name();
      expect(await ask("orders")).toMatchObject(REFUSED);
   });
});

describe("require", () => {
   beforeEach(() => under("require"));

   it("answers a host's version once its host has named the contract, also after a start", async () => {
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await own();
      // Of the copy that answered before it was the host's, too.
      expect(await ask("orders")).toMatchObject(NO_CONTRACT);
      expect(await ask("ruled")).toMatchObject(NO_CONTRACT);
      startAgain();
      expect(await ask("orders")).toMatchObject(NO_CONTRACT);
      await name();
      expect(await ask("orders")).toMatchObject(ANSWERS);
      startAgain();
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await breakOrders();
      expect(await ask("orders")).toMatchObject(REFUSED);
      expect(await ask("ruled")).toMatchObject(REFUSED);
   });

   it("judges a version that no host owns by the contract that the server captured", async () => {
      expect(await ask("orders")).toMatchObject(ANSWERS);
      await breakOrders();
      expect(await ask("orders")).toMatchObject(REFUSED);
   });
});
