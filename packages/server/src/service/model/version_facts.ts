// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one version of a package has worked out about its models.
 *
 * Versions may read the same compiled model, so nothing that depends on a
 * version (its connections, the tables bound to it, the place of its files)
 * may hang on the model. It is kept here: a {@link VersionFacts} belongs to
 * one version, and answers with one {@link ModelFacts} for each model that
 * version reads. What follows from a model alone may stay in a map keyed by
 * the model (`model_maps_ratchet.spec.ts` lists every such map).
 */

/**
 * One kind of fact, declared beside the code that works it out.
 *
 * A fact outlives the model in memory. So it must not hold the model, an object of
 * it, or a function that reads it: the model would stay, and no limit would count
 * it. Keep names and texts, and read the model again at each use.
 */
interface VersionFact<T> {
   readonly name: string;
   /** Never set: it carries the value's type. */
   readonly value?: T;
}

export function versionFact<T>(name: string): VersionFact<T> {
   return { name };
}

/** What one version knows of one model. */
export class ModelFacts {
   private readonly values = new Map<VersionFact<unknown>, unknown>();

   get<T>(fact: VersionFact<T>): T | undefined {
      return this.values.get(fact) as T | undefined;
   }

   set<T>(fact: VersionFact<T>, value: T): void {
      this.values.set(fact, value);
   }

   delete(fact: VersionFact<unknown>): void {
      this.values.delete(fact);
   }

   /** The fact, worked out by `make` the first time it is asked for. */
   getOrMake<T>(fact: VersionFact<T>, make: () => T): T {
      if (!this.values.has(fact)) this.values.set(fact, make());
      return this.values.get(fact) as T;
   }
}

/** One version's facts, by compiled model. A model no longer read takes its facts with it. */
export class VersionFacts {
   private readonly models = new WeakMap<object, ModelFacts>();

   of(modelDef: object): ModelFacts {
      let facts = this.models.get(modelDef);
      if (facts === undefined) {
         facts = new ModelFacts();
         this.models.set(modelDef, facts);
      }
      return facts;
   }

   /** Has `facts`, which may outlive the model, be those of `modelDef`. */
   keep(modelDef: object, facts: ModelFacts): void {
      this.models.set(modelDef, facts);
   }
}

/** The texts a model was compiled from, by href (`readCompiledTexts`). */
export const COMPILED_TEXTS =
   versionFact<ReadonlyMap<string, string>>("compiled texts");
