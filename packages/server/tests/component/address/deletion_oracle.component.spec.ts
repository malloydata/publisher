// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deletion oracle (docs/addressing-design.md §3): for every source of
 * every hammer corpus model that materializes, blank in turn each file its
 * compile read. A file whose removal changes the source's compiled
 * definition, or fails the compile, must be one the text walk hashed: the
 * source's own file or an ancestor's. The oracle assumes nothing about the
 * walk or the compiled form; it only reads what changes.
 */

import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { storedDeclarationTexts } from "../../../src/service/extracts/extract_scan";
import { modelDefOf } from "../../../src/service/governance/ir/compiled_model";
import { storedTextKey } from "../../../src/service/address/stored_address";
import {
   closeCorpus,
   HAMMER_URL,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../src/test_helpers/persist_corpus";

/** Each violation: a file whose removal changed a source the walk did not hash it for. */
const violations: string[] = [];
let checked = 0;
let root: string;

/** A compile of `files` at `entry`: each source's definition, or the error. */
async function definitions(
   files: ReadonlyMap<string, string>,
   entry: string,
   connections: FixedConnectionMap,
   read?: Set<string>,
): Promise<Record<string, string> | "failed"> {
   const runtime = new Runtime({
      urlReader: {
         readURL: async (url: URL) => {
            read?.add(url.href);
            const text = files.get(url.href);
            if (text === undefined) throw new Error(`not found: ${url.href}`);
            return text;
         },
      },
      connections,
   });
   try {
      const def = modelDefOf(
         await runtime.loadModel(new URL(entry)).getModel(),
      );
      const contents = (def as { contents: Record<string, unknown> }).contents;
      return Object.fromEntries(
         Object.entries(contents).map(([k, v]) => [k, JSON.stringify(v)]),
      );
   } catch {
      return "failed";
   }
}

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "deletion-oracle-"));
   const { models } = await hammerModels(materializes);
   for await (const model of releasingEach(models)) {
      const relative = model.entry.slice(HAMMER_URL.length);
      const pkg = relative.split("/")[0];
      const pkgRoot = path.join(
         root,
         model.label.replace(/[^\w.-]/g, "_"),
         pkg,
      );
      for (const [url, text] of model.files) {
         const rel = url.slice(HAMMER_URL.length);
         if (!rel.startsWith(`${pkg}/`)) continue;
         const file = path.join(pkgRoot, rel.slice(pkg.length + 1));
         fs.mkdirSync(path.dirname(file), { recursive: true });
         fs.writeFileSync(file, text);
      }
      const texts = await storedDeclarationTexts({ packagePath: pkgRoot });
      const connections = new FixedConnectionMap(
         new Map([...model.connections]),
         [...model.connections.keys()][0],
      );
      const read = new Set<string>();
      const before = await definitions(
         model.files,
         model.entry,
         connections,
         read,
      );
      if (before === "failed") continue;
      const modelPath = relative.slice(pkg.length + 1);
      for (const name of Object.keys(before)) {
         const text = texts.get(storedTextKey(modelPath, name));
         // Only the entry file's own definitions: an imported one is checked
         // where its own file is the entry.
         if (!text) continue;
         checked++;
         const hashed = new Set([
            modelPath,
            ...text.ancestors.map((a) => a.modelPath),
         ]);
         for (const url of read) {
            const rel = url.slice(HAMMER_URL.length);
            if (!rel.startsWith(`${pkg}/`)) continue;
            const file = rel.slice(pkg.length + 1);
            if (hashed.has(file)) continue;
            const blanked = new Map(model.files);
            blanked.set(url, "");
            const after = await definitions(blanked, model.entry, connections);
            if (after === "failed" || after[name] !== before[name]) {
               violations.push(
                  `${model.label} ${name}: ${file} ${after === "failed" ? "fails the compile" : "changes the definition"} but is not hashed`,
               );
            }
         }
      }
   }
}, 600000);

afterAll(async () => {
   await closeCorpus();
   fs.rmSync(root, { recursive: true, force: true });
});

describe("the deletion oracle over the hammer corpus", () => {
   it("finds every file a source's definition depends on among those its walk hashed", () => {
      // The corpus must be real: a loader regression that found nothing
      // would pass vacuously.
      expect(checked).toBeGreaterThan(100);
      expect(violations).toEqual([]);
   });
});
