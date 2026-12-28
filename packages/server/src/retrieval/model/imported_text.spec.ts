// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The entity index and the catalog of a held version read the listed files alone.
 * What they show of a view or a source that an imported file declares is what its
 * save keeps, the same as a package shows that has every file's text in memory.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { storeServing } from "../../test_helpers/get_context_join_fixture";
import { heldPackage, savedPackage } from "../../test_helpers/held_package";
import type { Package } from "../../service/package/package";
import type {
   BindingToServe,
   VersionToServe,
} from "../../service/package/version_to_serve";
import { withCatalogInput } from "./catalog";
import { getPackageIndex } from "./package_entities";

const REPOSITORY = path.resolve(import.meta.dir, "../../../../..");
const FIXTURES = path.resolve(import.meta.dir, "../../../tests/fixtures");

let root: string;
beforeAll(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "imported-text-")),
   );
});
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

/** `version`, noting in `read` each file whose model is read. */
function watched(version: VersionToServe, read: Set<string>): VersionToServe {
   const { binding } = version;
   const noting: BindingToServe = {
      ...binding,
      use: (paths, run) => {
         for (const each of paths) read.add(each);
         return binding.use(paths, run);
      },
   };
   return { ...version, binding: noting };
}

/** What the index and the catalog hold of the package in `folder`, and the files read for them. */
async function indexed(folder: string) {
   const { directory, record } = await savedPackage(folder);
   const read = new Set<string>();
   let paths: readonly string[] = [];
   const { pkg } = await heldPackage(folder, directory, record, 1 << 30, {
      through: (version) => {
         ({ paths } = version);
         return watched(version, read);
      },
   });
   const of = async (each: Package) => {
      const index = await getPackageIndex(
         new WeakMap(),
         storeServing(each),
         "env",
         path.basename(folder),
      );
      const { retrievalEntities, topology, sourceContext, droppedSources } =
         index;
      const catalog = await withCatalogInput(index, (input) => ({
         ...input,
         gated: [...input.gatedByContext],
         keyed: [...(input.partitionKeyByContext ?? [])],
         authorized: [...(input.authorizedByContext ?? [])],
         denied: [...(input.denyAllSources ?? [])],
         models: input.models.map(({ modelPath, sourceInfos }) => [
            modelPath,
            sourceInfos,
         ]),
      }));
      return structuredClone({
         retrievalEntities,
         topology: [...topology],
         sourceContext: [...sourceContext],
         droppedSources: [...(droppedSources ?? [])],
         catalog: JSON.parse(JSON.stringify(catalog)) as object,
      });
   };
   const alone = await of(pkg);
   const readAlone = [...read].sort();
   const held = pkg.modelsInUse!;
   // Whether a query holds the other files meanwhile makes no difference.
   const besideQueries = await held.use(paths, () => of(pkg));
   const fromTexts = await held.use(paths, (models) => {
      const byPath = new Map(
         paths.map((each, i) => [
            each,
            new Proxy(models[i]!, {
               get: (model, key) =>
                  key === "getDeclaredTexts"
                     ? () => undefined
                     : Reflect.get(model, key, model),
            }),
         ]),
      );
      return of(
         new Proxy(pkg, {
            get: (target, key) =>
               key === "modelsInUse"
                  ? undefined
                  : key === "getModel"
                    ? (each: string) => byPath.get(each)
                    : Reflect.get(target, key, target),
         }),
      );
   });
   return { alone, besideQueries, fromTexts, readAlone };
}

const TABLE = `duckdb.sql("SELECT 'a' AS k, 1 AS v")`;
const FILES = {
   "base.malloy": `// Both sources have one note.
#(doc) Every order.
source: orders is ${TABLE} extend {
  measure: total is v.sum()
  view: by_key is {
    group_by: k
    aggregate: total
  }
} refunds is ${TABLE} extend { view: by_value is { group_by: v } }

source: undocumented is orders extend { view: top is { select: k; limit: 1 } }

#" A short one.
source: short is ${TABLE} short_too is ${TABLE}

# tagged
source: tagged is ${TABLE} tagged_too is ${TABLE}

# hidden=[secret]
source: hides is ${TABLE} extend { view: secret is { group_by: v } }
`,
   "middle.malloy": `import "base.malloy"
source: extended is orders extend { view: own is { group_by: v } }
export { orders, refunds, undocumented, extended, short_too, tagged_too, hides }
`,
   "index.malloy": `import {
  sales is orders, returned is refunds, undocumented, extended, short_too,
  tagged_too, hides
} from "middle.malloy"
export { sales, returned, undocumented, extended, short_too, tagged_too, hides }
`,
};

describe("the index of a version whose files import each other", () => {
   it("has the text of each view and the doc of each source, wherever it is declared", async () => {
      const folder = path.join(root, "chain");
      fs.mkdirSync(folder);
      fs.writeFileSync(
         path.join(folder, "publisher.json"),
         JSON.stringify({ name: "chain", version: "1.0.0" }),
      );
      for (const [name, text] of Object.entries(FILES)) {
         fs.writeFileSync(path.join(folder, name), text);
      }
      const { alone, besideQueries, fromTexts, readAlone } =
         await indexed(folder);

      expect(readAlone).toEqual(["index.malloy"]);
      const code = (source: string, name: string) =>
         alone.retrievalEntities.find(
            (each) => each.source === source && each.name === name,
         )?.code;
      const byKey = "by_key is {\n    group_by: k\n    aggregate: total\n  }";
      expect(code("sales", "by_key")).toBe(byKey);
      expect(code("extended", "by_key")).toBe(byKey);
      expect(code("extended", "own")).toBe("own is { group_by: v }");
      expect(code("returned", "by_value")).toBe("by_value is { group_by: v }");
      expect(code("undocumented", "top")).toBe(
         "top is { select: k; limit: 1 }",
      );
      const doc = (name: string) =>
         alone.retrievalEntities.find(
            (each) => each.kind === "source" && each.name === name,
         )?.doc;
      expect(
         ["sales", "returned", "undocumented", "extended", "short_too"].map(
            doc,
         ),
      ).toEqual(["Every order.", "Every order.", "", "", "A short one."]);
      expect(doc("tagged_too")).toContain("tagged");
      expect(code("hides", "secret")).toBe("secret is { group_by: v }");
      expect(besideQueries).toEqual(alone);
      expect(fromTexts).toEqual(alone);
   });

   const packages = [
      ...["storefront", "governed-analytics", "clinical-records"].map((name) =>
         path.join(REPOSITORY, "examples", name),
      ),
      ...[
         "dashboards-convention",
         "dashboards-curated",
         "index-convention-test",
         "inherited-where-import",
         "malloynb-parity",
         "notebooks-malloyyo-surface",
         "reports-anywhere",
      ].map((name) => path.join(FIXTURES, name)),
   ];
   it.each(packages.map((each) => [path.basename(each), each]))(
      "is that of %s with every text in memory",
      async (name, from) => {
         const folder = path.join(root, name);
         fs.cpSync(from, folder, { recursive: true });
         const { alone, besideQueries, fromTexts } = await indexed(folder);
         expect(alone.retrievalEntities.length).toBeGreaterThan(0);
         expect(besideQueries).toEqual(alone);
         expect(fromTexts).toEqual(alone);
      },
      200_000,
   );
});
