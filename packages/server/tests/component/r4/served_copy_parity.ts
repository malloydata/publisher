// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A served copy compiled on the load worker against the one compiled on the
 * main thread, compared byte for byte: its compiled model (the IR the gates
 * are grafted on), its problems, the sources it re-roots, and, for every
 * query, the SQL it answers with and the tables it reads, or the decline it
 * gives instead. Shared by the conformance corpus (r4/conformance) and the G3
 * gate models (r4/served_copy_worker_parity).
 */

import { expect, spyOn } from "bun:test";
import type { LoadedFixture } from "../../../src/test_helpers/conformance/package_runner";
import { PackageLoadPool } from "../../../src/service/package/load/package_load_pool";
import { GeneratedFiles } from "../../../src/service/materialization/text/generated_files";
import type { ServedCopyServe } from "../../../src/service/materialization/serve/served_copy_serve";
import type { Model } from "../../../src/service/package/model";

/** One query a copy is compared on, with a caller's givens. */
export interface ParityQuery {
   malloy: string;
   givens?: Record<string, unknown>;
}

/** What a run of comparisons did, for a spec's closing check. */
export interface ParityTally {
   /** Copies a worker compiled and compared with the inline compile. */
   comparedOnWorker: number;
   /** Copies with nothing to compile (no table bound), compared inline with inline. */
   comparedWithoutCompile: number;
   workerPasses: number;
}

export function emptyTally(): ParityTally {
   return { comparedOnWorker: 0, comparedWithoutCompile: 0, workerPasses: 0 };
}

/** Everything a compiled copy answers with, as text. */
async function compiledCopyText(
   copy: ServedCopyServe,
   queries: readonly ParityQuery[],
): Promise<string> {
   const modelDef = await copy.compiledModelDef();
   const answers: unknown[] = [];
   for (const q of queries) {
      try {
         const answer = await copy.loadQuery(q.malloy, q.givens);
         answers.push({
            sql: await answer.runnable.getSQL({
               virtualMap: answer.virtualMap,
               givens: q.givens as never,
            }),
            tablesRead: answer.tablesRead.map((b) => b.tablePath),
            gateTablesRead: answer.gateTablesRead.map((b) => b.tablePath),
         });
      } catch (error) {
         answers.push({
            declined:
               (error as { code?: string }).code ??
               (error instanceof Error ? error.message : String(error)),
         });
      }
   }
   return withMintedIdsNumbered(
      JSON.stringify({
         modelDef,
         problems: copy.problems(),
         rerooted: [...(copy.rerootedSourceIDs() ?? [])].sort(),
         throughBase: [...copy.servedThroughBaseSourceIDs()].sort(),
         gateDeclined: [...copy.gateDeclinedSourceIDs()].sort(),
         answers,
      }),
   );
}

/**
 * `text` with each id a compile mints (a query source's name, a reference
 * id: random per compile, on either thread) numbered by first appearance, so
 * two compiles compare equal exactly when they agree on everything else,
 * which id stands where included.
 */
function withMintedIdsNumbered(text: string): string {
   const seen = new Map<string, number>();
   return text.replace(
      /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/g,
      (id) => {
         if (!seen.has(id)) seen.set(id, seen.size);
         return `<minted ${seen.get(id)}>`;
      },
   );
}

/**
 * The pool's `compileServedCopy`, waiting for its worker instead of
 * declining while it is busy, so every pass goes to the worker (the
 * inline fallback is the product's, and would make the comparison
 * inline against inline). Counts the passes the worker took.
 */
function everyPassOnTheWorker(): {
   taken: () => number;
   restore: () => void;
} {
   const offer = PackageLoadPool.prototype.compileServedCopy;
   let taken = 0;
   const spy = spyOn(
      PackageLoadPool.prototype,
      "compileServedCopy",
   ).mockImplementation(function (
      this: PackageLoadPool,
      ...args: Parameters<typeof offer>
   ) {
      return (async () => {
         const until = Date.now() + 60_000;
         for (;;) {
            const pending = offer.apply(this, args);
            if (pending) {
               taken++;
               return pending;
            }
            if (Date.now() > until) {
               throw new Error("no load worker became free for a pass");
            }
            await Bun.sleep(5);
         }
      })();
   });
   return { taken: () => taken, restore: () => spy.mockRestore() };
}

/** Each served answer to `queries`, as text, for a copy already compiled. */
async function answersText(
   run: (q: ParityQuery) => Promise<unknown>,
   queries: readonly ParityQuery[],
): Promise<string> {
   const out: unknown[] = [];
   for (const q of queries) out.push(await run(q));
   return withMintedIdsNumbered(JSON.stringify(out));
}

/**
 * Compile each model's copy on the worker, then inline, and compare: the
 * copy itself, and, when `run` is given, every query run end to end through
 * the model (its gates grafted on the copy, its rows and metadata). The
 * copies are left compiled inline.
 */
export async function compareModels(
   fixture: LoadedFixture,
   tally: ParityTally,
   queriesOf: (modelPath: string) => readonly ParityQuery[],
   run?: (modelPath: string, q: ParityQuery) => Promise<unknown>,
): Promise<void> {
   for (const modelPath of fixture.pkg.getModelPaths()) {
      const model = fixture.pkg.getModel(modelPath) as Model;
      if (!model?.servedCopySourceIDs()) continue;
      const copy = (model as unknown as { servedCopy: ServedCopyServe })
         .servedCopy;
      const queries = queriesOf(modelPath);
      const runAll = run
         ? () => answersText((q) => run(modelPath, q), queries)
         : async () => "";

      // On the worker: every pass, none inline.
      const worker = everyPassOnTheWorker();
      const inline = spyOn(GeneratedFiles.prototype, "loadModel");
      copy.invalidate();
      const onWorker = await compiledCopyText(copy, queries);
      // The copy's compiles only: a run compiles other legs' variants too.
      const inlineOnWorker = inline.mock.calls.length;
      const taken = worker.taken();
      const ranOnWorker = await runAll();
      worker.restore();
      inline.mockRestore();

      // On the main thread: the pool declines every pass.
      const declined = spyOn(
         PackageLoadPool.prototype,
         "compileServedCopy",
      ).mockReturnValue(undefined);
      copy.invalidate();
      const onMain = await compiledCopyText(copy, queries);
      const ranOnMain = await runAll();
      declined.mockRestore();

      expect(inlineOnWorker).toBe(0);
      expect(onWorker).toBe(onMain);
      expect(ranOnWorker).toBe(ranOnMain);
      if (taken > 0) {
         tally.comparedOnWorker++;
         tally.workerPasses += taken;
      } else {
         tally.comparedWithoutCompile++;
      }
   }
}
