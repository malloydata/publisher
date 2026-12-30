// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where each extract build that one package version (or the package under
 * development) has bound is. A manifest names only its destination, whose
 * settings may since name another files path, store or catalog; there the
 * build is lost, and is never read, until another is made.
 *
 * What is kept of a build is written when it is first bound and never again
 * for that build, whoever binds it: a second bind of one manifest, after a
 * move, does not make the new place the build's.
 *
 * A version's are also kept in its binding row (`version_bindings`), so that
 * a move made while the server was down is seen too. This is that row's one
 * writer, so it also keeps the tables that the version's manifest named when it
 * was last bound ({@link BoundTables}), for a start that cannot read the manifest,
 * and the keys of the saved models that answer from its stored tables, which so
 * stay on disk while a start cannot read those tables.
 */

import type { components } from "../../api";
import {
   buildPlaceDigest,
   catalogServerOf,
   hasLastingPlace,
   placeOf,
} from "../address/connection_identity";
import {
   outputsOfGoodModels,
   VERSION_OUTPUT,
} from "../address/compiler_output";
import stated from "../address/compiler_output.json";
import type { BuildStanding } from "../materialization/domain/extract_resolution";
import type { CommitTag } from "../materialization/domain/extract_snapshots";
import type {
   FreshnessManifest,
   ManifestEntry,
} from "../materialization/domain/types";
import { redactLocation } from "../../redaction";
import type { StoredVersionBinding } from "../../storage/DatabaseInterface";

type ApiConnection = components["schemas"]["Connection"];

/** The tables that a version's manifest named when it was last bound. */
export interface BoundTables {
   /** The manifest's. Kept without its user and query, which can hold a credential. */
   location: string;
   digest: string | null;
   /** By address: a warehouse's, and those in a storage destination. */
   tables: Readonly<FreshnessManifest>;
   extracts: Readonly<Record<string, ManifestEntry>>;
}

/** One build of an extract, as its manifest entry names it. */
export interface NamedBuild {
   address: string;
   generation: number;
   snapshot: number;
}

/**
 * The row they are kept in. Its text holds no credential: a place is a digest,
 * and a server the catalog's host and port.
 */
export interface PlacesRow {
   /** The version's content, which a publish again after a refused one can change. */
   content: string;
   /** What it holds; undefined where there is none. */
   read(): Promise<RowText | undefined>;
   /** Whether it was written: not while the version is not registered. */
   write(row: RowText): Promise<boolean>;
   failed(what: "read" | "write", error: unknown): void;
}

type RowText = Omit<StoredVersionBinding, "contentHash">;

/** The number a later release changes when it writes the row otherwise. */
const ROW_FORMAT = 1;

interface KeptBuild {
   generation: number;
   snapshot: number;
   /** The destination it was first bound in ({@link placeOf}). */
   place: string;
   /** That place is known to this process alone, and is not written. */
   passing?: true;
   /** Where its commit says its files are, once read; most builds before 0.31.0 say nothing. */
   files?: string;
   /** The id in its commit, once read (none in some old builds), and the catalog's server then. */
   mark?: { nonce: string | undefined; server: string };
}

/**
 * How many builds of an address are kept. A bind that failed, the copy a
 * reload replaces and a query under way can each still read an earlier one.
 */
const KEPT_BUILDS = 4;

const inOrder = (keys: readonly string[]) => [...new Set(keys)].sort();

const GOOD = outputsOfGoodModels(stated);

/**
 * The keys of the saved models that `row` names: none in one of another format, and
 * none that another compiler made, which nothing reads any more. An earlier release's
 * count while their keys are still this one's.
 */
export function modelsOfRow({ binding }: Pick<RowText, "binding">): string[] {
   const { format, models } = JSON.parse(binding) as {
      format?: unknown;
      models?: { compilerOutput: string; keys: string[] };
   };
   return format === ROW_FORMAT && models && GOOD.has(models.compilerOutput)
      ? models.keys
      : [];
}

export class ExtractPlaces {
   /** By address, then by generation and snapshot, the last bound last. */
   private readonly kept = new Map<string, Map<string, KeptBuild>>();
   /** Set once it was read: until then, a write could lose what it holds. */
   private row: PlacesRow | undefined;
   private reading: { content: string; done: Promise<void> } | undefined;
   private writing: Promise<void> | undefined;
   private unwritten = false;
   private tables: BoundTables | undefined;
   /** The keys of the saved models that the last binds use, in order. */
   private models: readonly string[] = [];
   /** The version's, as last given, whether or not its row could be read. */
   private content: string | undefined;
   /** The version has a row, read or not. */
   private hasRow = false;

   get size(): number {
      return this.kept.size;
   }

   /** The version is deleted, and its row with it. */
   clear(): void {
      this.kept.clear();
      this.row = this.reading = this.tables = this.content = undefined;
      this.models = [];
      this.unwritten = this.hasRow = false;
   }

   /** What the row holds of the manifest at `location`; undefined where it holds another one's, or none. */
   tablesOf(location: string): BoundTables | undefined {
      return this.tables?.location === redactLocation(location)
         ? this.tables
         : undefined;
   }

   /**
    * Keep `keys` as those of the saved models that the version's bind uses. A bind
    * that is not `isWhole` could not read all it needs, so what was kept stays too.
    * The caller waits for the row by {@link save} or {@link keepTables}.
    */
   keepModels(keys: readonly string[], isWhole: boolean): void {
      const models = inOrder(isWhole ? keys : [...this.models, ...keys]);
      if (JSON.stringify(models) === JSON.stringify(this.models)) return;
      this.models = models;
      this.unwritten = true;
   }

   /**
    * Keep `tables` as what the version is bound to. Answers whether the row holds
    * them, or there is no row to hold them (a package under development). The
    * manifest's digest is reported only after that: a host drops older tables by
    * it.
    */
   async keepTables(given: BoundTables): Promise<boolean> {
      const tables = { ...given, location: redactLocation(given.location) };
      const { tables: known } = this;
      if (
         known?.location !== tables.location ||
         known.digest !== tables.digest ||
         tables.digest === null
      ) {
         this.tables = tables;
         this.unwritten = true;
      }
      const kept = this.tables;
      await this.save();
      // Another manifest's, once one is kept meanwhile.
      if (this.tables !== kept) return false;
      return !this.hasRow || (this.row !== undefined && !this.unwritten);
   }

   /**
    * Keep them in `row` too: read once, before the version's first bind here,
    * and written after each change. One that cannot be read is read again at
    * the next load, and not written before that. For other content than
    * before, what is known of the builds stays, and goes into the new row.
    */
   keepIn(row: PlacesRow): Promise<void> {
      const { content } = row;
      this.hasRow = true;
      if (this.row?.content === content) return Promise.resolve();
      if (this.reading?.content === content) return this.reading.done;
      // The tables are of the content they were bound for.
      if (this.content !== undefined && this.content !== content) {
         this.tables = undefined;
         this.models = [];
      }
      this.content = content;
      this.row = undefined;
      const done = row
         .read()
         .then(
            (held) => {
               // Else deleted meanwhile.
               if (this.reading?.done !== done) return;
               // What was known before; the row itself is not written again.
               this.unwritten =
                  this.size > 0 ||
                  this.tables !== undefined ||
                  this.models.length > 0;
               try {
                  this.restore(held);
               } catch (error) {
                  row.failed("read", error);
               }
               this.row = row;
               void this.save();
            },
            (error: unknown) => row.failed("read", error),
         )
         .finally(() => {
            if (this.reading?.done === done) this.reading = undefined;
         });
      this.reading = { content, done };
      return done;
   }

   /**
    * Write what the row does not hold yet. One that cannot be written fails
    * nothing: the next change or load writes it.
    */
   save(): Promise<void> {
      return (this.writing ??= this.write().finally(() => {
         this.writing = undefined;
      }));
   }

   private async write(): Promise<void> {
      while (this.row && this.unwritten) {
         const { row } = this;
         this.unwritten = false;
         try {
            if (await row.write(this.rowText())) continue;
         } catch (error) {
            row.failed("write", error);
         }
         this.unwritten = this.row !== undefined;
         return;
      }
   }

   private changed(): void {
      this.unwritten = true;
      void this.save();
   }

   private rowText(): RowText {
      const extracts = [...this.kept].flatMap(([address, builds]) =>
         [...builds.values()]
            .filter(({ passing }) => !passing)
            .map((build) => ({ address, ...build })),
      );
      const { tables, models } = this;
      return {
         manifestPath: tables?.location ?? null,
         manifestDigest: tables?.digest ?? null,
         binding: JSON.stringify({
            format: ROW_FORMAT,
            extracts,
            ...(models.length > 0 && {
               models: { compilerOutput: VERSION_OUTPUT, keys: models },
            }),
            ...(tables && {
               bound: { tables: tables.tables, extracts: tables.extracts },
            }),
         }),
      };
   }

   /** Of a build bound since as well, what the row holds is the older, and stands. */
   private restore(row: RowText | undefined): void {
      if (row === undefined) return;
      const held = JSON.parse(row.binding) as {
         format?: unknown;
         bound?: Omit<BoundTables, "location" | "digest">;
         extracts?: ({ address: string } & KeptBuild)[];
      };
      if (held.format !== ROW_FORMAT) return;
      this.models = inOrder([...modelsOfRow(row), ...this.models]);
      if (held.bound && row.manifestPath !== null) {
         this.tables ??= {
            location: row.manifestPath,
            digest: row.manifestDigest,
            ...held.bound,
         };
      }
      const since = [...this.kept].flatMap(([address, builds]) =>
         [...builds.values()].map((build) => ({ address, build })),
      );
      this.kept.clear();
      for (const { address, ...build } of held.extracts ?? [])
         this.keep(address, build);
      for (const { address, build } of since)
         this.keep(address, this.of({ ...build, address }) ?? build);
   }

   /**
    * `build` is bound now, in `destination` as it is set now. Whether its
    * commit is still to be read.
    */
   bound(build: NamedBuild, destination: ApiConnection): boolean {
      const known = this.of(build);
      const kept = known ?? firstBound(build, destination);
      this.keep(build.address, kept);
      if (!known) this.changed();
      return kept.mark === undefined;
   }

   /**
    * Whether `build` can be read or extended on a session attached to
    * `attached`: the settings that session was opened with, never a later
    * look at them. `commit` is what the attached catalog says of the build;
    * without it, a server the build was not yet found on leaves the answer
    * open. Queries, incremental builds and chained builds all ask this.
    */
   standing(
      build: NamedBuild,
      attached: ApiConnection,
      commit?: CommitTag,
   ): BuildStanding {
      const kept = this.of(build) ?? firstBound(build, attached);
      const server = catalogServerOf(attached);
      if (kept.place !== placeOf(attached)) return "elsewhere";
      if (commit && !kept.mark) {
         kept.files = commit.place;
         kept.mark = { nonce: commit.nonce, server };
         this.keep(build.address, kept);
         this.changed();
      }
      if (this.elsewhere(build, attached)) return "elsewhere";
      const { mark } = kept;
      if (!mark || !commit) {
         return mark && mark.server !== server ? "unconfirmed" : "here";
      }
      if (
         mark.nonce !== commit.nonce ||
         (mark.nonce === undefined && mark.server !== server)
      ) {
         return "elsewhere";
      }
      if (mark.server !== server) {
         mark.server = server;
         this.changed();
      }
      return "here";
   }

   /** Whether `build` is known to be at another place than `destination`. */
   elsewhere(build: NamedBuild, destination: ApiConnection): boolean {
      const kept = this.of(build);
      return (
         kept !== undefined &&
         (kept.place !== placeOf(destination) ||
            (kept.files !== undefined &&
               kept.files !== buildPlaceDigest(destination)))
      );
   }

   private of(build: NamedBuild): KeptBuild | undefined {
      return this.kept.get(build.address)?.get(keyOf(build));
   }

   /** Keep `build` as the last bound of `address`. */
   private keep(address: string, build: KeptBuild): void {
      const builds = this.kept.get(address) ?? new Map<string, KeptBuild>();
      this.kept.set(address, builds);
      builds.delete(keyOf(build));
      builds.set(keyOf(build), build);
      for (const key of builds.keys()) {
         if (builds.size <= KEPT_BUILDS) break;
         builds.delete(key);
      }
   }
}

const keyOf = ({
   generation,
   snapshot,
}: Pick<NamedBuild, "generation" | "snapshot">) => `${generation}:${snapshot}`;

const firstBound = (
   { generation, snapshot }: NamedBuild,
   destination: ApiConnection,
): KeptBuild => ({
   generation,
   snapshot,
   place: placeOf(destination),
   ...(hasLastingPlace(destination) ? {} : { passing: true }),
});
