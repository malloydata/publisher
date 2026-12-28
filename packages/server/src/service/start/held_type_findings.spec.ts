// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a held version says of a column that this release reads as another spelling of its type. */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { answerTo } from "../../test_helpers/every_query";
import { sha256Hex } from "../address/digest";
import { withModel } from "../package/load_package";

const KEY = ["pkg", "1.0.0"] as const;

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

const findings = async () =>
   (await stand.server.loaded())
      .getInputFindings()
      .map(({ code, severity, cause, location, detail }) => ({
         code,
         severity,
         cause,
         source: location?.sourceName,
         columns: detail?.tableColumns,
         capturedBy: detail?.capturedBy,
      }));

it("warns of a column that this release spells otherwise than the one that captured the contract", async () => {
   await stand.server.publish({
      "m.malloy": "source: o is warehouse.table('orders')",
   });
   const service = stand.server.environment.getVersionService()!;
   const version = await service.getVersion(...KEY);
   const kept = await stand.server.store.getWholeVersionContract!(
      "env-1",
      ...KEY,
   );
   const forms = JSON.parse(kept!.file);
   const [input] = forms.schema.inputs;
   const column = input.columns.find(
      (c: { nativeType?: string }) => c.nativeType === "INTEGER",
   );
   column.nativeType = "INT4";
   forms.schema.capturedBy = { publisher: "0.30.1", malloy: "0.0.1" };
   const text = JSON.stringify(forms);
   const file = path.join(await service.folderPath(version), "..", "host.json");
   fs.writeFileSync(file, text);
   await stand.server.environment.reloadVersionInputs("pkg", version, {
      contract: { location: file, hash: sha256Hex(text) },
   });
   const pkg = await stand.server.loaded();
   await pkg.checkInputs();
   expect(await findings()).toMatchObject([
      {
         code: "load-type-field-remapped",
         severity: "warn",
         cause: "contract",
         source: "o",
         columns: [column.name],
         capturedBy: forms.schema.capturedBy,
      },
   ]);
   expect(
      await withModel(pkg, "m.malloy", (model) =>
         answerTo(model!, "run: o -> { aggregate: n is count() }"),
      ),
   ).toMatchObject({ rows: ['{"n":3}'] });
});
