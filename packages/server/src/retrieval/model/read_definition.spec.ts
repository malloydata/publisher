// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ModelDef } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import { compileURL } from "../../service/core/compile_root";
import { readDefinitionOf } from "./catalog";

const PACKAGE = path.resolve("publisher_data", "env", "shop", "1.0.0");

/** A model whose file has the URL `url`, with `location` on its source and its field. */
function model(url: string, location: () => object): ModelDef {
   const given = `6:region${url.length}:${url}`;
   return {
      givens: { [given]: { name: "region", id: given, location: location() } },
      contents: {
         orders: {
            type: "table",
            name: "orders",
            sourceID: `orders@${url}`,
            location: location(),
            fields: [
               { name: "id", type: "number", location: location() },
               {
                  name: "seen",
                  type: "string",
                  e: { node: "given", id: given, at: location() },
                  location: location(),
               },
            ],
         },
      },
   } as unknown as ModelDef;
}

describe("the read definition of a source", () => {
   it("names each file in the package's own folder, in keys and texts", () => {
      const compiled = compileURL("m.malloy").href;
      const own = pathToFileURL(path.join(PACKAGE, "m.malloy")).href;
      const at = (url: string) => () => ({ url });
      const digest = readDefinitionOf(
         model(compiled, at(compiled)),
         "orders",
         PACKAGE,
      );
      expect(digest).toBeDefined();
      expect(digest).toBe(readDefinitionOf(model(own, at(own)), "orders"));
      expect(digest).not.toBe(
         readDefinitionOf(model(compiled, at(compiled)), "orders"),
      );
   });

   // Each field and expression has a location, and no location is part of the
   // definition. Naming them blocked the main thread at each catalog build.
   it("reads no location", () => {
      const url = compileURL("m.malloy").href;
      let read = 0;
      const def = model(url, () =>
         Object.defineProperty({}, "url", {
            enumerable: true,
            get: () => {
               read++;
               return url;
            },
         }),
      );
      expect(readDefinitionOf(def, "orders", PACKAGE)).toBeDefined();
      expect(read).toBe(0);
   });
});
