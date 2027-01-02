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
import type {
   AskedStrings,
   CopyReport,
   WrittenModel,
} from "../../materialization";
import type { WrittenSaves } from "../../materialization/domain/binding";
import { copyReportsOf } from "./copy_reports";
import type { SavedFile } from "./models_in_memory";
import type { VersionFile } from "./version_file";
import {
   definitionIdentityAt,
   type SurfaceFile,
} from "../../model/published_surface";
import {
   type BindReads,
   type BoundVersion,
   withoutPassedKeys,
   withoutThoseOnKeysOf,
} from "../../materialization";
import { ModelFacts } from "../../model/version_facts";

type ModelFile = VersionFile["files"][number];
type Failed = Extract<ModelFile, { state: "failed" }>["failed"];
type Input = Extract<ModelFile, { state: "refused" }>["inputs"][number];

/** What a version's compile gave: its file, and what its file does not say. */
interface CompiledVersion {
   /** `compiledVersionKey`. */
   key: string;
   version: VersionFile;
}

/** What is bound to a version. */
interface VersionBinding {
   /** The stored tables, by `sourceEntityId`. */
   tables: Readonly<Record<string, object>>;
   /** The models that answer from them, all saved or found to give none. */
   written?: readonly WrittenModel[];
   /** By the key of a form among `written`, what it says of its sources. */
   reports?: ReadonlyMap<string, CopyReport>;
   /** Of the manifest they come from. Absent: they come from the server's own runs. */
   manifestDigest?: string;
   /** How its sources compare strings, asked for these tables. */
   strings?: AskedStrings;
   /** What the bind gave, for the queries that read these tables. */
   bound?: BoundVersion;
   /** What the bind read, which a later one may go on from. */
   reads?: BindReads;
   /**
    * One bind read each table of a manifest and left none out, so a bind of the same
    * entries gives the same again. What changes it otherwise drops this.
    */
   isSettled?: true;
}

/** What there is of one model file. */
type FileState =
   | { state: "saved"; file: SavedFile }
   /** Its text is at fault. */
   | { state: "failed"; failed: Failed }
   /** Inputs it reads could not be read. */
   | { state: "refused"; inputs: readonly Input[] }
   /** Its save was gone and could not be made again. A restart or a reload tries anew. */
   | { state: "lost"; error: Error };

const NOTHING_BOUND: VersionBinding = { tables: {} };

/** A version as one query sees it. */
class ServedVersion {
   private readonly files: ReadonlyMap<string, ModelFile>;
   /**
    * Which load answers: another when the version's content, its inputs or what
    * is bound change. Undefined before the first compile.
    */
   readonly servedRevision: string | undefined;

   constructor(
      readonly compiled: CompiledVersion | undefined,
      readonly binding: VersionBinding,
      /** Why a save could not be made again, by key. A bind does not change it. */
      readonly lost: Map<string, Error>,
      private readonly facts = new Map<string, ModelFacts>(),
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

   /** It answers from the same tables, whose manifest has these bytes now. */
   withManifestDigest(digest: string): ServedVersion {
      const { compiled, binding, lost, facts } = this;
      const { bound } = binding;
      return new ServedVersion(
         compiled,
         {
            ...binding,
            manifestDigest: digest,
            ...(bound && {
               bound: {
                  ...bound,
                  status: { ...bound.status, boundManifestDigest: digest },
                  ...(bound.row && { row: { ...bound.row, digest } }),
               },
            }),
         },
         lost,
         facts,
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
         return { state: "refused", inputs: file.inputs };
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
      return writtenSavesOf(this.binding.written ?? [], read);
   }

   /** Each file that reads a bound table, with the report of its model over the tables. */
   copyReports(): { modelPath: string; report?: CopyReport }[] {
      const { written = [], reports } = this.binding;
      return copyReportsOf(written, reports);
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
}

export class VersionRecord {
   private now = new ServedVersion(undefined, NOTHING_BOUND, new Map());
   private binds = { begun: 0, landed: 0, last: Promise.resolve() };
   /** What {@link forgetPassedKeys} was given, with how many binds had begun. */
   private forgotten: { begun: number; addresses: ReadonlySet<string> }[] = [];

   /** Tells a query that runs whether {@link unbind} was called since it began. */
   private taken = { isLost: false };

   /** The version as it is now. */
   get current(): ServedVersion {
      return this.now;
   }

   /** Serve what a compile gave: at a start, a publish, a capture or a reload. */
   compile(compiled: CompiledVersion): void {
      this.now = new ServedVersion(compiled, this.now.binding, new Map());
   }

   /**
    * Begins a bind, which then reads for a while. What this answers runs `write`,
    * the bind's row and {@link bind}, unless a bind that began later has landed:
    * then false. One at a time, or an older row could land on a newer one.
    */
   beginBind(): (write: () => Promise<void>) => Promise<boolean> {
      const { binds } = this;
      const began = ++binds.begun;
      return (write) => {
         const lands = binds.last.then(async () => {
            if (binds.landed > began) return false;
            await write();
            // It may have read these before they were forgotten.
            for (const { begun, addresses } of this.forgotten) {
               if (began <= begun) this.withoutPassedKeys(addresses);
            }
            this.forgotten = this.forgotten.filter(
               ({ begun }) => began < begun,
            );
            binds.landed = began;
            return true;
         });
         binds.last = lands.then(
            () => {},
            () => {},
         );
         return lands;
      };
   }

   /**
    * No query reads a bound table from now on, nor an extract's copy: it may be another
    * by now. What must not be answered live waits for the next bind, so which stored
    * tables are bound stays known. A bind that began before this lands no more.
    */
   unbind(): void {
      const lose = () => {
         this.taken.isLost = true;
         this.taken = { isLost: false };
         const { bound, written, reports } = this.now.binding;
         this.bind({
            tables: {},
            ...(bound && {
               bound: {
                  ...bound,
                  extracts: {},
                  snapshot: { ...bound.snapshot, lost: () => true },
               },
               written,
               reports,
            }),
         });
      };
      lose();
      void this.beginBind()(async () => lose());
   }

   /**
    * The tables at `addresses` are about to be written: no query relies on a key check
    * that passed over their rows of before, until a bind that begins after this.
    */
   forgetPassedKeys(addresses: ReadonlySet<string>): void {
      const { begun, landed } = this.binds;
      if (landed < begun) this.forgotten.push({ begun, addresses });
      this.withoutPassedKeys(addresses);
   }

   /** Whether {@link forgetPassedKeys} would leave a file without its model over the tables. */
   isCompiledOnKeysOf(addresses: ReadonlySet<string>): boolean {
      const { written = [] } = this.now.binding;
      return withoutThoseOnKeysOf(written, addresses).length < written.length;
   }

   private withoutPassedKeys(addresses: ReadonlySet<string>): void {
      const { bound, written, isSettled: _, ...binding } = this.now.binding;
      if (!bound) return;
      this.bind({
         ...binding,
         bound: withoutPassedKeys(bound, addresses),
         // A run binds again first, without the checks, so there is seldom one.
         ...(written && { written: withoutThoseOnKeysOf(written, addresses) }),
      });
   }

   /**
    * What was worked out about its models counts no more: some of it was asked of a
    * database, and a connection may lead to another one now.
    */
   forgetFacts(): void {
      const { compiled, binding, lost } = this.now;
      this.now = new ServedVersion(compiled, binding, lost);
   }

   /** The manifest that is bound was written again, and holds the same entries. */
   isWrittenAgain(digest: string): void {
      this.now = this.now.withManifestDigest(digest);
   }

   /** Bind `next` in place of all that is bound. */
   bind({ bound, ...next }: VersionBinding): void {
      const { compiled, lost } = this.now;
      const { taken } = this;
      const snapshot = bound && {
         ...bound.snapshot,
         lost: (address: string) =>
            taken.isLost || bound.snapshot.lost?.(address) === true,
      };
      this.now = new ServedVersion(
         compiled,
         {
            ...next,
            ...(bound && { bound: { ...bound, snapshot: snapshot! } }),
         },
         lost,
      );
   }
}

/** What answers from the tables of `written`, as `writtenSaves` gives it of those bound. */
export function writtenSavesOf(
   written: readonly WrittenModel[],
   read: (key: string) => Promise<object | undefined>,
): WrittenSaves {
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
