// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The {@link Model}s of a version that keeps no model in memory, while they are used. */

import type { ModelDef } from "@malloydata/malloy";
import type { QueryBoundaryPolicy } from "../model/model_policy";
import { PackageModelPolicy } from "../model/model_policy";
import type {
   BindingToServe,
   VersionToServe,
   ModelInUse,
} from "./version_to_serve";
import type { Model } from "./model";

interface ModelsInUseParts {
   version: VersionToServe;
   /** {@link VersionToServe.errorOf}, as a caller may read it. */
   errorOf: VersionToServe["errorOf"];
   /** Whether discovery is curated, and what each file admits. */
   curated: boolean;
   boundaries: ReadonlyMap<string, QueryBoundaryPolicy>;
   /** The path in a package of the file that an import names by `url`. */
   pathOf(url: string): string | undefined;
   /** Gives `policy` what it says of the tables bound now. */
   serve(policy: PackageModelPolicy, binding: BindingToServe): void;
   hydrate(
      path: string,
      used: ModelInUse,
      from: { policy: PackageModelPolicy; binding: BindingToServe },
   ): Model;
   /** Stands in for a file that has no model. */
   failed(path: string, error: Error, policy: PackageModelPolicy): Model;
}

/** The models over one binding. A query keeps the one it began with. */
class ModelsOfBinding {
   readonly policy = new PackageModelPolicy();
   private readonly boundaries: Map<string, QueryBoundaryPolicy>;
   /** By the model in memory, so a `Model` goes when that does. */
   private readonly models = new WeakMap<object, Model>();
   private readonly inUse = new Map<
      string,
      { model: Model; uses: number; needsImports?: boolean }
   >();

   constructor(
      private readonly parts: ModelsInUseParts,
      readonly binding: BindingToServe,
   ) {
      this.boundaries = new Map(parts.boundaries);
      this.policy.setDiscoveryCuration(parts.curated);
      this.policy.setQueryBoundaries(this.boundaries);
      this.policy.setSiblingModelDefResolver((url): ModelDef | undefined => {
         const path = parts.pathOf(url);
         return path === undefined
            ? undefined
            : this.inUse.get(path)?.model.getModelDef();
      });
      parts.serve(this.policy, binding);
   }

   get(path: string): Model | undefined {
      return this.inUse.get(path)?.model;
   }

   /** So for a file whose save does not say plainly that it needs none. */
   needsImports(path: string): boolean {
      return this.inUse.get(path)?.needsImports !== false;
   }

   async use<R>(
      paths: readonly string[],
      run: () => R | Promise<R>,
   ): Promise<R> {
      const { errorOf, failed } = this.parts;
      const errors = new Map(
         paths.flatMap((path) => {
            const error = errorOf(path);
            return error ? [[path, error] as const] : [];
         }),
      );
      const readable = paths.filter((path) => !errors.has(path));
      return this.binding.use(readable, async (used) => {
         const held: string[] = [];
         const hold = (
            path: string,
            make: () => Model,
            needsImports?: boolean,
         ) => {
            const now = this.inUse.get(path);
            if (now) now.uses++;
            else this.inUse.set(path, { model: make(), uses: 1, needsImports });
            held.push(path);
         };
         try {
            readable.forEach((path, i) =>
               hold(
                  path,
                  () => this.modelOf(path, used[i]),
                  used[i].needsImports,
               ),
            );
            for (const [path, error] of errors) {
               hold(path, () => failed(path, error, this.policy));
            }
            return await run();
         } finally {
            for (const path of held) {
               const now = this.inUse.get(path)!;
               if (--now.uses === 0) this.inUse.delete(path);
            }
         }
      });
   }

   private modelOf(path: string, used: ModelInUse): Model {
      const { modelDef } = used.compiled as { modelDef?: object };
      const known = modelDef && this.models.get(modelDef);
      if (known) return known;
      if (modelDef) this.policy.versionFacts.keep(modelDef, used.facts);
      const boundary = this.boundaries.get(path);
      if (boundary?.layout) {
         // A report proves by its own text that what it declares is built on the surface.
         this.boundaries.set(path, {
            ...boundary,
            derivationText: used.compiled.modelSourceText,
         });
      }
      const model = this.parts.hydrate(path, used, this);
      if (modelDef) this.models.set(modelDef, model);
      return model;
   }
}

export class ModelsInUse {
   private readonly byBinding = new WeakMap<BindingToServe, ModelsOfBinding>();
   /** Those that something uses, with how often. */
   private readonly used = new Map<ModelsOfBinding, number>();

   constructor(private readonly parts: ModelsInUseParts) {}

   get version(): VersionToServe {
      return this.parts.version;
   }

   get errorOf(): VersionToServe["errorOf"] {
      return this.parts.errorOf;
   }

   private get now(): ModelsOfBinding {
      const { binding } = this.version;
      let models = this.byBinding.get(binding);
      if (!models) {
         models = new ModelsOfBinding(this.parts, binding);
         this.byBinding.set(binding, models);
      }
      return models;
   }

   /**
    * What `run` answers over the models at `paths`: undefined where there is no such file.
    * Those of the files that they import are in use too.
    */
   use<R>(
      paths: readonly string[],
      run: (models: (Model | undefined)[]) => R | Promise<R>,
   ): Promise<R> {
      return this.usingNow((now) =>
         now.use(this.withImports(paths), () =>
            run(paths.map((path) => now.get(path))),
         ),
      );
   }

   /**
    * {@link use} without the files that they import: for what a model says of itself,
    * never for a query, whose access rules may need the others.
    */
   useAlone<R>(
      paths: readonly string[],
      run: (models: (Model | undefined)[]) => R | Promise<R>,
   ): Promise<R> {
      const known = new Set(this.version.paths);
      return this.usingNow((now) =>
         now.use(
            [...new Set(paths)].filter((path) => known.has(path)),
            () => run(paths.map((path) => now.get(path))),
         ),
      );
   }

   /**
    * {@link use} for one file. The files that it imports are read only when a query of it
    * may need them, so that a large version does not fill the memory with files that
    * nothing reads.
    */
   useOne<R>(
      path: string,
      run: (model: Model | undefined) => R | Promise<R>,
   ): Promise<R> {
      if (!this.version.paths.includes(path)) {
         return this.use([path], ([model]) => run(model));
      }
      return this.usingNow((now) => {
         const answer = () => run(now.get(path));
         return now.use([path], () =>
            now.needsImports(path) || this.readsStoredTables(path)
               ? now.use(this.withImports([path]), answer)
               : answer(),
         );
      });
   }

   private usingNow<R>(read: (now: ModelsOfBinding) => Promise<R>): Promise<R> {
      const { now } = this;
      this.used.set(now, (this.used.get(now) ?? 0) + 1);
      return read(now).finally(() => {
         const left = this.used.get(now)! - 1;
         if (left > 0) this.used.set(now, left);
         else this.used.delete(now);
      });
   }

   /**
    * So where the version does not say which files read one. It names no notebook, which
    * is answered live and has no copy to serve.
    */
   private readsStoredTables(path: string): boolean {
      const { stored } = this.version;
      return !stored || "failed" in stored || path in stored.reached;
   }

   /**
    * The model of the file at `path`, which something uses now: what is read of it
    * beside its queries is the same under every binding. It throws for one that
    * nothing uses.
    */
   inUse(path: string): Model | undefined {
      if (!this.version.paths.includes(path)) return undefined;
      for (const models of this.used.keys()) {
         const model = models.get(path);
         if (model) return model;
      }
      throw new Error(`The model of ${path} is read outside withModel.`);
   }

   /** `paths` that are model files, and every file that they import, at any depth. */
   private withImports(paths: readonly string[]): string[] {
      const { listing, paths: files } = this.version;
      const known = new Set(files);
      const found = new Set(paths.filter((path) => known.has(path)));
      for (const path of found) {
         for (const next of listing.imports[path] ?? []) found.add(next);
      }
      // A file in a folder that no package lists has no model of its own.
      return [...found].filter((path) => known.has(path));
   }
}
