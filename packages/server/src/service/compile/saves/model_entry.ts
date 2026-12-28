// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A saved model as memory holds it: what the save held, Malloy's query model, and
 * the copies that queries compile against. Every version that has the key uses
 * the same one, so nothing here may come from a version, a package or a
 * connection. A query brings its own runtime.
 */

import type { Model, ModelDef, ModelMaterializer } from "@malloydata/malloy";
import { shareQueryModel } from "../../model/ir/compiled_model";
import type { HydrationRuntime } from "../../model/model_runtime";
import type { SavedModel } from "./saved_model";

/**
 * How many bytes of memory each takes, for each byte of the save's text. Measured
 * at a text of 25 MiB: the model 1.4 of the heap and up to 2 of the process, a full
 * copy 0.8, and the query model 0.4 after 1,152 queries.
 */
const MODEL_PER_SAVED_BYTE = 2;
const COPY_PER_SAVED_BYTE = 1;
const QUERY_MODEL_PER_SAVED_BYTE = 0.5;

/** The most copies of one saved model. The one used longest ago goes first. */
export const MOST_COPIES = 32;

/** A model that queries compile against, with one query model for all of them. */
class QueryableModel {
   private queryModel: Model["queryModel"] | undefined;

   constructor(
      readonly modelDef: ModelDef,
      /** Told once, when the query model is built. */
      private readonly built: () => void,
   ) {}

   /** The model on `runtime`, whose connections and givens its queries use. */
   async over(runtime: HydrationRuntime): Promise<ModelMaterializer> {
      const materializer = runtime._loadModelFromModelDef(this.modelDef);
      await this.share(materializer);
      return materializer;
   }

   /** Has queries on `materializer`, which is of this model, use the one query model. */
   async share(materializer: ModelMaterializer): Promise<void> {
      const model = await materializer.getModel();
      if (this.queryModel) shareQueryModel(model, this.queryModel);
      else {
         this.queryModel = model.queryModel;
         this.built();
      }
   }
}

interface CopyOf {
   /** Says all that `make` reads besides the model it is given. */
   key: string;
   /** Gives the copy. It must not write to the model it is given. */
   make(model: ModelDef): ModelDef;
   /** Whether `make` copies all of the model. Otherwise the two share what is the same in both. */
   whole: boolean;
   /** Of a notebook: copy the model after its cell of this number. */
   cell?: number;
}

interface Copy {
   model: QueryableModel;
   bytes: number;
}

export class ModelEntry {
   private readonly own = new Map<ModelDef, QueryableModel>();
   /** Used longest ago first. */
   private readonly copies = new Map<string, Copy>();

   constructor(
      readonly saved: SavedModel,
      private readonly savedBytes: number,
      /** Told of each change of the memory this takes, beyond {@link bytes}. */
      private readonly grew: (bytes: number) => void,
   ) {}

   /** The memory of the model alone, before a query has used it. */
   get bytes(): number {
      return this.savedBytes * MODEL_PER_SAVED_BYTE;
   }

   /**
    * The saved model. With `cell`, that of a notebook after its cell of that
    * number. The cells share what they import, which the save holds once, so the
    * query model of each is counted as one over the whole save: at most that.
    */
   model(cell?: number): QueryableModel {
      const modelDef = this.modelDefOf(cell);
      let model = this.own.get(modelDef);
      if (!model) {
         const bytes = this.savedBytes * QUERY_MODEL_PER_SAVED_BYTE;
         model = new QueryableModel(modelDef, () => this.grew(bytes));
         this.own.set(modelDef, model);
      }
      return model;
   }

   /**
    * A copy of the saved model, made once for each `key`.
    */
   copy({ key, make, whole, cell }: CopyOf): QueryableModel {
      const id = JSON.stringify([cell ?? null, key]);
      let copy = this.copies.get(id);
      if (!copy) {
         const count = (bytes: number) => {
            made.bytes += bytes;
            // One that has left is no longer counted.
            if (this.copies.get(id) === made) this.grew(bytes);
         };
         const made: Copy = {
            model: new QueryableModel(make(this.modelDefOf(cell)), () =>
               count(this.savedBytes * QUERY_MODEL_PER_SAVED_BYTE),
            ),
            bytes: 0,
         };
         copy = made;
         this.copies.set(id, copy);
         if (whole) count(this.savedBytes * COPY_PER_SAVED_BYTE);
      }
      this.copies.delete(id);
      this.copies.set(id, copy);
      for (const [oldest, { bytes }] of this.copies) {
         if (this.copies.size <= MOST_COPIES) break;
         this.copies.delete(oldest);
         this.grew(-bytes);
      }
      return copy.model;
   }

   private modelDefOf(cell: number | undefined): ModelDef {
      if (cell === undefined) return this.saved.model;
      const saved = this.saved.cells?.[cell];
      if (saved?.type !== "code") {
         throw new Error(`Cell ${cell} of the notebook has no code.`);
      }
      return saved.model;
   }
}
