// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extract declarations that cannot be read are never read as
 * "none": the binder's `targetsOf` and `boundPhysicals` reject, the
 * connection routes answer 503 rather than serve as an undeclaring package,
 * and the load gate fails the load.
 */

import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ServiceUnavailableError } from "../../errors";
import { applyLoadGates, type LoadGatedPackage } from "../package_load_gates";
import { ExtractBinder } from "./extract_binding";
import { routeExtractTargets } from "./extract_route_policy";

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "extract-closed-"));
afterAll(() => fs.rmSync(tmp, { recursive: true, force: true }));

/** A package whose declarations do not bind (an `into=` that names no table). */
function unreadableBinder(): { config: MalloyConfig; binder: ExtractBinder } {
   fs.writeFileSync(
      path.join(tmp, "m.malloy"),
      `#(extract) into="credible" freshness.window="1h"
query: orders_extract is pg.table('public.orders') -> { select: id }
`,
   );
   const config = new MalloyConfig({ connections: {} });
   const binder = new ExtractBinder(
      { packageName: "sales", packagePath: tmp },
      {
         environmentName: "e",
         destinations: () => [],
         destinationConfig: () => config,
      },
      async () => {
         throw new Error("no connection is read");
      },
   ).register(config);
   return { config, binder };
}

describe("unreadable extract declarations fail closed", () => {
   it("the binder rejects rather than answer no targets or tables", async () => {
      const { binder } = unreadableBinder();
      await expect(binder.targetsOf("credible")).rejects.toThrow();
      await expect(binder.boundPhysicals()).rejects.toThrow();
      await expect(binder.declarations()).rejects.toThrow();
   });

   it("the connection routes answer 503", async () => {
      const { config } = unreadableBinder();
      const refusal = await routeExtractTargets(config, "credible").catch(
         (e: unknown) => e,
      );
      expect(refusal).toBeInstanceOf(ServiceUnavailableError);
   });

   it("the load gate fails the load", async () => {
      const pkg = {
         getPackageName: () => "sales",
         formatAuthorSqlRefusals: async () => "",
         extractReaderStoredFindings: async () => {
            throw new Error("the declarations could not be read");
         },
      } as unknown as LoadGatedPackage;
      await expect(applyLoadGates(pkg)).rejects.toThrow(
         "the declarations could not be read",
      );
   });
});
