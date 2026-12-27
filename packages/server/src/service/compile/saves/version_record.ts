// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What is always in memory of a version: the keys of its saved models, the names
 * they export, and what is bound to it. It holds no model.
 *
 * A query takes {@link VersionRecord.current} once and keeps it to its end. A
 * capture or a bind puts another in its place in one step, so no query sees half
 * of either, and what was worked out over the old one starts again.
 */

import { compileURL } from "../../core/compile_root";
import { servedRevisionKey } from "../../address/compiled_model_key";
import type { WrittenModel } from "../../materialization";
import type { WrittenSaves } from "../../materialization/domain/binding";
import type { SavedFile } from "./models_in_memory";
import type { VersionFile } from "./version_file";
import {
   definitionIdentityAt,
   type SurfaceFile,
} from "../../model/published_surface";
import { ModelFacts } from "../../model/version_facts";

type ModelFile = VersionFile["files"][number];
type Failed = Extract<ModelFile, { state: "failed" }>["failed"];
type Input = Extract<ModelFile, { state: "refused" }>["inputs"][number];

/** What a version's compile gave: its file, and what its file does not say. */
interface CompiledVersion {
   /** `compiledVersionKey`. */
   key: string;
   version: VersionFile;
   /** Why an input could not be read, asked for a file that is refused. */
   whyUnread?(input: Input): string | undefined;
}

/** What is bound to a version. `A`: what a database answered about one model. */
interface VersionBinding<A> {
   /** The stored tables, by `sourceEntityId`. */
   tables: Readonly<Record<string, object>>;
   /** The models that answer from them, all saved or found to give none. */
   written?: readonly WrittenModel[];
   /** Of the manifest they come from. Absent: they come from the server's own runs. */
   manifestDigest?: string;
   /** The stored identity of each connection that `answers` was asked on. */
   identities: ReadonlyMap<string, string>;
   /** By the key of a model's save, then by connection. */
   answers: ReadonlyMap<string, ReadonlyMap<string, A>>;
}

/** What there is of one model file. */
type FileState =
   | { state: "saved"; file: SavedFile }
   /** Its text is at fault. */
   | { state: "failed"; failed: Failed }
   /** Inputs it reads could not be read. `why`: what the last try to read one said. */
   | { state: "refused"; inputs: (Input & { why?: string })[] }
   /** Its save was gone and could not be made again. A restart or a reload tries anew. */
   | { state: "lost"; error: Error };

const NOTHING_BOUND: VersionBinding<never> = {
   tables: {},
   identities: new Map(),
   answers: new Map(),
};

/** A version as one query sees it. */
class ServedVersion<A> {
   private readonly files: ReadonlyMap<string, ModelFile>;
   private readonly facts = new Map<string, ModelFacts>();
   /**
    * Which load answers: another when the version's content, its inputs or what
    * is bound change. Undefined before the first compile.
    */
   readonly servedRevision: string | undefined;

   constructor(
      readonly compiled: CompiledVersion | undefined,
      readonly binding: VersionBinding<A>,
      /** Why a save could not be made again, by key. A bind does not change it. */
      readonly lost: Map<string, Error>,
   ) {
      this.files = new Map(
         compiled?.version.files.map((file) => [file.path, file]),
      );
      const { tables, manifestDigest } = binding;
      this.servedRevision =
         compiled &&
         servedRevisionKey(
            compiled.key,
            manifestDigest !== undefined
               ? { manifestDigest }
               : Object.keys(tables).length > 0
                 ? { binding: tables }
                 : null,
         );
   }

   /** The model file at `path` in the package. Undefined: there is none. */
   file(path: string, make: SavedFile["make"]): FileState | undefined {
      const file = this.files.get(path);
      if (!file) return undefined;
      if (file.state === "failed") {
         return { state: "failed", failed: file.failed };
      }
      if (file.state === "refused") {
         const inputs = file.inputs.map((input) => {
            const why = this.compiled?.whyUnread?.(input);
            return { ...input, ...(why !== undefined && { why }) };
         });
         return { state: "refused", inputs };
      }
      const { key } = file;
      const error = this.lost.get(key);
      if (error) return { state: "lost", error };
      return {
         state: "saved",
         file: { key, make, lost: (error) => void this.lost.set(key, error) },
      };
   }

   /**
    * What answers from the bound tables, each undefined where nothing was written
    * for it. `read` gives what the save of a key holds, undefined where there is
    * none, which throws.
    */
   writtenSaves(
      read: (key: string) => Promise<object | undefined>,
   ): WrittenSaves {
      const { written = [] } = this.binding;
      const saveOf = async (key: string | undefined) => {
         if (key === undefined) return undefined;
         const value = await read(key);
         if (!value) throw new Error("A saved model is missing.");
         return { key, value };
      };
      return {
         form: (path, block) =>
            saveOf(
               written.find(
                  (one) =>
                     one.kind === "form" &&
                     one.modelPath === path &&
                     one.block === block,
               )?.key,
            ),
         small: (path, sourceID) =>
            saveOf(
               written.find(
                  (one) =>
                     one.kind !== "form" &&
                     one.modelPath === path &&
                     one.table.sourceID === sourceID,
               )?.key,
            ),
      };
   }

   /**
    * What says which names a caller may reach (`publishedSurface`). No save is
    * read, so a report comes without its text: the query gives it from the
    * report's model, or the sources that the report itself declares are refused.
    */
   surfaceFiles(): SurfaceFile[] {
      return [...this.files.values()].map((file) => {
         const saved = file.state === "saved" ? file : undefined;
         type Names = NonNullable<typeof saved>["exports"]["sources"];
         const defined = (names: Names = []) =>
            names.map(({ name, declaredAt }) => ({
               name,
               ...(declaredAt && {
                  identity: definitionIdentityAt(
                     compileURL(declaredAt.path).href,
                     declaredAt,
                  ),
               }),
            }));
         return {
            path: file.path,
            exports: () => ({
               sources: defined(saved?.exports.sources),
               queries: defined(saved?.exports.queries),
            }),
            ...(file.report && { report: file.report }),
         };
      });
   }

   /**
    * What this version has worked out about the model saved under `key`. Kept
    * here, so it stays when the model leaves memory: a fact must not hold the
    * model, or the model never leaves.
    */
   factsOf(key: string): ModelFacts {
      let facts = this.facts.get(key);
      if (!facts) this.facts.set(key, (facts = new ModelFacts()));
      return facts;
   }

   /**
    * What `connection` answered about the model saved under `key`. Undefined
    * when it was not asked, or was asked as another `identity` than it has now:
    * then the answer is another database's, and it is to be asked again.
    */
   answer(key: string, connection: string, identity: string): A | undefined {
      const { identities, answers } = this.binding;
      return identities.get(connection) === identity
         ? answers.get(key)?.get(connection)
         : undefined;
   }

   /**
    * `next`, with each answer that it lacks and this version has: a database
    * that could not be asked is judged by its last answer. Not when its identity
    * changed or is not known.
    */
   carriedInto(next: VersionBinding<A>): VersionBinding<A> {
      const answers = new Map(next.answers);
      for (const { key } of this.files.values()) {
         const kept = new Map(answers.get(key));
         for (const [connection, answer] of this.binding.answers.get(key) ??
            []) {
            const identity = next.identities.get(connection);
            const same =
               identity !== undefined &&
               identity === this.binding.identities.get(connection);
            if (same && !kept.has(connection)) kept.set(connection, answer);
         }
         if (kept.size > 0) answers.set(key, kept);
      }
      return { ...next, answers };
   }
}

export class VersionRecord<A> {
   private now = new ServedVersion<A>(undefined, NOTHING_BOUND, new Map());

   /** The version as it is now. */
   get current(): ServedVersion<A> {
      return this.now;
   }

   /** Serve what a compile gave: at a start, a publish, a capture or a reload. */
   compile(compiled: CompiledVersion): void {
      this.now = new ServedVersion(compiled, this.now.binding, new Map());
   }

   /** Bind `next` in place of all that is bound. */
   bind(next: VersionBinding<A>): void {
      const { compiled, lost } = this.now;
      this.now = new ServedVersion(compiled, this.now.carriedInto(next), lost);
   }
}
