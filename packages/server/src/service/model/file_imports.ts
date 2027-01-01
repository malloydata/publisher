// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One spelling of a file's URL in every compiled model. Malloy keeps the URL of the
 * file it compiles as given (`my%20models/a.malloy`), and decodes that of a file it
 * imports (`my models/a.malloy`), so one source would have two sourceIDs. Plans,
 * tables and saves are keyed by the first.
 *
 * Imports no driver: the package-load worker reads it too.
 */

import {
   CacheManager,
   InMemoryModelCache,
   Malloy,
   type Connection,
   type LookupConnection,
   type ModelDef,
   type URLReader,
   type VirtualMap,
} from "@malloydata/malloy";
import "../core/annotations/tag_copies";
import "../core/native_type_names";
import { overlayKey } from "../core/overlay_key";
import { modelDefOfModel } from "./ir/compiled_model";

/** What a file's own compile reads, beside its text. */
interface CompiledOver {
   connections: LookupConnection<Connection>;
   virtualMap?: VirtualMap;
}

/**
 * Gives a compile each import whose URL Malloy decoded as the model of the file
 * compiled by itself. Any other import is left to Malloy, and so is one that does not
 * compile, for its importer to say why. Keeps nothing past its runtime.
 *
 * A model given so brings no warnings to its importer, as any import from a cache
 * (Malloy's `Model.problems`). A package model's own compile says them; those of a file
 * that is no package model (one in a folder with a dot) are not said where its path is
 * escaped.
 */
export class FileImports extends CacheManager {
   constructor(
      readonly over: CompiledOver,
      private readonly made = new Map<string, ModelDef | undefined>(),
      /** The files whose compiles this one is for: files can import each other. */
      private readonly within: ReadonlySet<string> = new Set(),
   ) {
      super(new InMemoryModelCache());
   }

   override async getCachedModelDef(
      reader: URLReader,
      asked: string,
   ): ReturnType<CacheManager["getCachedModelDef"]> {
      const url = overlayKey(asked);
      if (url === asked || this.within.has(url)) return undefined;
      if (!this.made.has(url)) {
         this.made.set(url, await this.compiled(reader, url));
      }
      const modelDef = structuredClone(this.made.get(url));
      return modelDef && { modelDef, invalidationKeys: {} };
   }

   override async setCachedModelDef(
      ..._: Parameters<CacheManager["setCachedModelDef"]>
   ): Promise<boolean> {
      return false;
   }

   private async compiled(
      urlReader: URLReader,
      url: string,
   ): Promise<ModelDef | undefined> {
      const { over, made, within } = this;
      const cacheManager = new FileImports(
         over,
         made,
         new Set([...within, url]),
      );
      try {
         return modelDefOfModel(
            await Malloy.compile({
               connections: over.connections,
               virtualMap: over.virtualMap,
               url: new URL(url),
               urlReader,
               cacheManager,
            }),
         );
      } catch {
         return undefined;
      }
   }
}
