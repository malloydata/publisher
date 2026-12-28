// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored contract with a password or a signed link in one of its texts is
 * handed out by no answer, and neither the refusal nor the log repeats the text.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { VersionController } from "../../controller/version.controller";
import {
   BadRequestError,
   internalErrorToHttpError,
   VersionContractNotFoundError,
} from "../../errors";
import { logger } from "../../logger";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { sha256Hex } from "../address/digest";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}`,
};
const KEY = ["pkg", "1.0.0"] as const;
const LINK = "https://reader:hunter2@files.example.com/orders.csv";

interface Forms {
   schema: {
      inputs: { handle: string }[];
      unstorable?: { connectionName: string; handle: string }[];
   };
   [other: string]: unknown;
}

let stand: HeldServer;
let restore: (() => void)[];
beforeEach(async () => {
   restore = [];
   stand = await heldServer(
      (makeSaves) => makeSaves,
      () => ({}),
   );
   await stand.server.publish(FILES);
});
afterEach(async () => {
   for (const each of restore) each();
   await stand.close();
});

/** From here on the store has the version's contract as `edit` leaves it. */
async function storeHas(edit: (forms: Forms) => void): Promise<string> {
   const { store } = stand.server;
   const kept = (await store.getWholeVersionContract!("env-1", ...KEY))!;
   const forms = JSON.parse(kept.file) as Forms;
   edit(forms);
   const file = JSON.stringify(forms);
   const spy = spyOn(store, "getWholeVersionContract").mockImplementation(
      async () => ({ ...kept, file, hash: sha256Hex(file) }),
   );
   restore.push(() => spy.mockRestore());
   return file;
}

/** `GET …/versions/1.0.0/contract`. */
const route = () =>
   new VersionController({
      getEnvironment: async () => stand.server.environment,
   } as never).getContract("e1", ...KEY);

/** A reload with `strict`, which answers the contract for its host to keep. */
const reload = async () => {
   const { environment } = stand.server;
   const row = await environment.getVersionService()!.getVersion(...KEY);
   return environment.reloadVersionInputs("pkg", row, { strict: true });
};

const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => undefined,
      (error: unknown) => error as Error,
   );

const inATable = ({ schema }: Forms) => {
   schema.inputs[0].handle = LINK;
};
const amongTheUnstored = ({ schema }: Forms) => {
   schema.unstorable = [{ connectionName: "warehouse", handle: LINK }];
};
const elsewhere = (forms: Forms) => {
   forms.note = LINK;
};

describe.each([
   ["a table's path", inATable],
   ["an input whose types it could not store", amongTheUnstored],
   ["another text of the file", elsewhere],
])("a contract with a password in %s", (_where, edit) => {
   it("is not handed out by the contract route", async () => {
      await storeHas(edit);
      const warn = spyOn(logger, "warn");
      restore.push(() => warn.mockRestore());
      const error = await thrownBy(route());
      expect(error).toBeInstanceOf(VersionContractNotFoundError);
      expect(error!.message).toContain("cannot be handed out");
      const { status, json } = internalErrorToHttpError(error!);
      expect(status).toBe(404);
      expect(JSON.stringify(json)).not.toContain("hunter2");
      const logged = warn.mock.calls.filter(([message]) =>
         String(message).includes("is not handed out"),
      );
      expect(logged).toHaveLength(1);
      expect(JSON.stringify(warn.mock.calls)).not.toContain("hunter2");
   });

   it("is not handed out to a reload with strict", async () => {
      await storeHas(edit);
      const error = await thrownBy(reload());
      expect(error).toBeInstanceOf(BadRequestError);
      expect(error!.message).toContain("cannot be handed out");
      const { json } = internalErrorToHttpError(error!);
      expect(JSON.stringify(json)).not.toContain("hunter2");
   });
});

it("hands out a contract with no such text, as the file has it", async () => {
   const file = await storeHas((forms) => {
      // A placeholder is no password.
      forms.note = "https://reader:<password>@files.example.com/orders.csv";
   });
   const { origin, contractFile, contractHash, contractsMalloy } =
      (await route()) as Record<string, unknown>;
   expect({ origin, contractFile, contractHash }).toEqual({
      origin: "captured",
      contractFile: file,
      contractHash: sha256Hex(file),
   });
   expect(contractsMalloy).toContain("orders");
   const { contract, inputs } = await reload();
   expect(contract!.schema).toEqual(
      (JSON.parse(file) as Forms).schema as never,
   );
   expect(inputs).toHaveLength(1);
});
