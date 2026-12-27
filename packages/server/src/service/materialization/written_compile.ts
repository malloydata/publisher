// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compiles one of the models that `written_models.ts` names, from the saved model
 * of its file: the same text, by the same code, that a query compiles for a version
 * with no saves. What it answers is saved, also when it did not compile.
 *
 * The load worker runs this: import nothing that opens a database.
 */

import {
   MalloyConfig,
   type Connection,
   type LookupConnection,
   type ModelDef,
   type VirtualMap,
} from "@malloydata/malloy";
import { parseSourceID } from "../core/source_identity";
import { modelDefOfModel } from "../model/ir/compiled_model";
import { knowingEmbeds } from "../inputs/embedded_texts";
import { makeHydrationRuntime } from "../model/model_runtime";
import { COMPILED_TEXTS, ModelFacts } from "../model/version_facts";
import {
   planModelPersistedQueries,
   planModelPersistedViews,
} from "./plan/persisted_view";
import {
   planSourceRollups,
   rollupGateEnforcedAtRead,
} from "./plan/rollup_plan";
import { buildThatHolds } from "./plan/table_build";
import type { MaterializedTableCatalog } from "./serve/query_path";
import { PersistedQueryServe } from "./serve/query_variants";
import { RollupVariantServe } from "./serve/rollup_variants";
import type { CopyReport } from "./serve/copy_report";
import {
   openedModel,
   savedVariantOf,
   type SavedServedCopy,
   type SavedVariant,
} from "./serve/saved_copy";
import { ServedCopyServe } from "./serve/served_copy_serve";
import { PersistedViewServe } from "./serve/view_variants";
import { servedPackageFiles } from "./text/package_files";
import { SourceMap } from "./text/source_map";
import type { WrittenModel } from "./written_models";

export type { WrittenModel };

/** The model file that a model is written from, as its save holds it. */
interface WrittenFrom {
   /** The package's folder. */
   folder: string;
   model: ModelDef;
   /** The model of another file of the package that this one imports. */
   modelAt(url: string): ModelDef | undefined;
   /** `model`, and those of all the files it imports. */
   models: readonly ModelDef[];
   /** The texts that the file was compiled from, its own and its imports', by URL. */
   texts: ReadonlyMap<string, string>;
   connections: LookupConnection<Connection>;
}

/** Throws when what stopped the compile may not be the text's fault. */
export async function compileWritten(
   written: WrittenModel,
   from: WrittenFrom,
): Promise<{ save: SavedServedCopy | SavedVariant; report?: CopyReport }> {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => knowingEmbeds(from.models, from.connections));
   return written.kind === "form"
      ? formOf(written, from, config)
      : { save: savedVariantOf(await smallModelOf(written, from, config)) };
}

function hostOf(modelPath: string, { model, texts }: WrittenFrom) {
   const facts = new ModelFacts();
   facts.set(COMPILED_TEXTS, texts);
   return {
      modelPath: () => modelPath,
      modelDef: () => model,
      facts: () => facts,
   };
}

async function formOf(
   { modelPath, bindings, plans, block }: WrittenModel & { kind: "form" },
   from: WrittenFrom,
   config: MalloyConfig,
): ReturnType<ServedCopyServe["compileOne"]> {
   const { folder, model, modelAt, texts } = from;
   const files = servedPackageFiles(folder, modelPath, config, texts);
   const runtime = makeHydrationRuntime(folder, config);
   let ranOut: RangeError | undefined;
   const form = new ServedCopyServe({
      ...hostOf(modelPath, from),
      siblingModelDef: modelAt,
      quiet: true,
      compileElsewhere: async ({ files: written, virtualMap }) => {
         try {
            const loaded = await files.loadModel(written, {
               virtualMap: asTables(virtualMap),
            });
            const compiled = await loaded.materializer.getModel();
            return {
               materializer: loaded.materializer,
               def: modelDefOfModel(compiled),
               runtime,
            };
         } catch (error) {
            if (error instanceof RangeError) ranOut = error;
            throw error;
         }
      },
   });
   const fileOf = (sourceID: string) => {
      const url = parseSourceID(sourceID)?.url;
      return url === undefined ? undefined : modelAt(new URL(url).href);
   };
   form.setContext(folder, config, plans, (sourceID) =>
      [model, fileOf(sourceID)]
         .map((one) => one && SourceMap.of(one).node(sourceID)?.def)
         .find((def) => def !== undefined),
   );
   const saved = await form.compileOne(bindings, block);
   // It leaves out what does not compile, and this was no fault of the text.
   if (ranOut) throw ranOut;
   return saved;
}

/**
 * A handle can start with a digit, which no table's name in SQL does. The name is
 * only in a text that is compiled here, and a query writes that text again.
 */
function asTables(handles: VirtualMap): VirtualMap {
   return new Map(
      [...handles].map(([connection, tables]) => [
         connection,
         new Map([...tables.keys()].map((handle) => [handle, `t${handle}`])),
      ]),
   );
}

async function smallModelOf(
   { kind, modelPath, table }: Exclude<WrittenModel, { kind: "form" }>,
   from: WrittenFrom,
   config: MalloyConfig,
) {
   const { folder, model } = from;
   const { sourceID, binding, columns } = table;
   const catalog: MaterializedTableCatalog = {
      planned: new Map(
         binding
            ? [
                 [
                    sourceID,
                    {
                       sourceID,
                       name: binding.sourceName,
                       sourceEntityId: binding.virtualHandle,
                       origin: kind,
                       columns,
                    },
                 ],
              ]
            : [],
      ),
      bound: {},
   };
   const author = openedModel(model, { packagePath: folder, config });
   const host = {
      ...hostOf(modelPath, from),
      catalog: () => catalog,
      modelMaterializer: () => author.materializer,
      planModelPersistedViews,
      planModelPersistedQueries,
      planSourceRollups,
      rollupGateEnforcedAtRead,
   };
   const views = new PersistedViewServe(host);
   const leg =
      kind === "rollup"
         ? new RollupVariantServe(host)
         : kind === "view"
           ? views
           : new PersistedQueryServe(host, views);
   leg.setContext(folder, config);
   const variant = await leg.compileOne(sourceID, table);
   const build = binding
      ? undefined
      : await variant.materializer
           ?.getModel()
           .then((compiled) =>
              buildThatHolds(author.runtime, compiled, sourceID),
           );
   return { ...variant, ...(build && { build }) };
}
