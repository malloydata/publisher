// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one writer of what a loaded copy serves, both tiers together, and of
 * whether it serves live. Every bind site asks it,
 * under its own row of {@link BIND_POLICY}, whether to skip, to check the
 * plan first, and to apply a source's two tiers: the database tables the
 * models compile over (`Package.reloadAllModels`, or a bind over the models
 * that serve) and the extract generations in a storage destination
 * (`PackageMaterialization.bindCompiled`). No other code in the environment
 * moves either tier (`reload_all_models_callers_ratchet.spec.ts`).
 *
 * The caller holds the lock of the copy's package or version.
 */
import { logger } from "../../logger";
import { errMessage } from "../../utils";
import type { FreshnessManifest } from "../materialization/domain/types";
import type { Package } from "../package";
import { simulationActive } from "../simulation";
import { BIND_POLICY, type BindPolicy, type BindSite } from "./bind_policy";
import type { SourcedEntries } from "./binding_sources";

/** Why a site binds nothing: the guard of its row that stopped it. */
export type BindSkip = "simulation" | "host_manifest" | "host_owned";

/** What the coordinator asks of the environment. */
export interface BindingPorts {
   /**
    * Whether the owner of the version `pkg` is a copy of excludes this
    * server's run store (`ownerPolicy(owner).bindingSources`): a version a
    * host owns. An unversioned copy has no owner and never is.
    */
   ownerExcludesRunStore(pkg: Package): boolean;
   /** Check the plan for containers that appeared, before a bind admits tables built elsewhere. */
   replan(pkg: Package): Promise<unknown>;
}

/** How an apply went, for a site that reports it. */
export interface TierApply {
   /** A guard of the site's row stopped the bind: nothing was applied. */
   skipped?: BindSkip;
   /** The database tier was applied (a recompile was asked for, or a bind made). */
   databaseApplied: boolean;
   /** What `Package.reloadAllModels` answered: the models were recompiled. */
   recompiled: boolean;
}

export interface ApplyOptions {
   /** Passed to the database tier's recompile. */
   ifChanged?: boolean;
   /**
    * The row's transient-unread hold, unless false: a restore of a binding
    * never holds back, since what serves while it runs is not one to keep.
    */
   hold?: boolean;
   /** Filled with the tier being applied, so a caller can say which step failed. */
   at?: { tier?: "database" | "extracts" };
   /** Logged with a put-back that fails (see {@link DatabaseTierBoundError}). */
   context?: Record<string, unknown>;
}

/**
 * A bind's extract tier failed after its database tier moved, and the
 * database tier could not be put back: the new database tables serve.
 */
export class DatabaseTierBoundError extends Error {
   constructor(readonly extractError: unknown) {
      super(
         `The bind's extracts did not bind, and its stored tables serve: ${errMessage(extractError)}`,
      );
   }
}

export class BindingCoordinator {
   constructor(private readonly ports: BindingPorts) {}

   /** `site`'s row. */
   policy(site: BindSite): BindPolicy {
      return BIND_POLICY[site];
   }

   /** The guard of `site`'s row that stops a bind to `pkg`, if one does. */
   skip(pkg: Package, site: BindSite): BindSkip | undefined {
      const policy = BIND_POLICY[site];
      if (policy.simulationSkip && simulationActive()) return "simulation";
      if (
         (policy.hostManifestSkip === true ||
            (policy.hostManifestSkip === "versioned" &&
               pkg.getVersionId() !== undefined)) &&
         pkg.getManifestLocation()
      ) {
         return "host_manifest";
      }
      if (policy.ownerCheck && this.ports.ownerExcludesRunStore(pkg)) {
         return "host_owned";
      }
      return undefined;
   }

   /** What a bind of `site` does before it reads columns: the plan check, when its row asks for one. */
   async prepare(pkg: Package, site: BindSite): Promise<void> {
      if (BIND_POLICY[site].replanBeforeBind) await this.ports.replan(pkg);
   }

   /**
    * Apply `entries` to `pkg` in the shape `site`'s row gives, unless a guard
    * of the row skips it: the database tier, then the extract tier. With the row's `atomicTiers`, an extract
    * tier that fails after the database tier moved puts the database tier
    * back, and throws {@link DatabaseTierBoundError} when it cannot.
    */
   async apply(
      pkg: Package,
      site: BindSite,
      entries: SourcedEntries,
      options: ApplyOptions = {},
   ): Promise<TierApply> {
      const policy = BIND_POLICY[site];
      // The row's guards hold however the site reached here.
      const skipped = this.skip(pkg, site);
      if (skipped !== undefined) {
         return { skipped, databaseApplied: false, recompiled: false };
      }
      const mz = pkg.materialization();
      // Both `had*` reads before either tier applies: each tier's apply
      // overwrites what its guard reads.
      const hadExtracts = mz.hasBoundExtractEntries();
      const databaseBefore = policy.atomicTiers
         ? mz.boundTables().boundDatabaseEntries()
         : undefined;
      const at = options.at ?? {};
      const result: TierApply = { databaseApplied: false, recompiled: false };
      const database = entries.database;
      at.tier = "database";
      if (database !== undefined) {
         if (policy.database === "recompile") {
            if (
               Object.keys(database).length > 0 ||
               mz.binding.hasBoundTableNameManifest()
            ) {
               // A table served from a stored table now whose read failed on
               // a transient database error stops the recompile before it
               // changes anything; a restore never holds back.
               const hold = policy.transientUnreadHold
                  ? options.hold === false
                     ? new Set<string>()
                     : mz.binding.servedTableIds()
                  : undefined;
               result.databaseApplied = true;
               result.recompiled = await pkg.reloadAllModels(database, {
                  ...(options.ifChanged !== undefined
                     ? { ifChanged: options.ifChanged }
                     : {}),
                  ...(hold !== undefined
                     ? { refuseTransientlyUnread: hold }
                     : {}),
               });
            }
         } else if (policy.database === "bind") {
            if (Object.keys(database).length > 0) {
               result.databaseApplied = true;
               await mz.bindCompiled({
                  database,
                  observed: await mz.binding.readDatabaseColumns(database),
               });
            }
         }
      }
      const extracts = entries.extracts;
      const applyExtracts =
         policy.extracts === "always"
            ? true
            : policy.extracts === "changed"
              ? (extracts !== undefined && Object.keys(extracts).length > 0) ||
                hadExtracts
              : policy.extracts === "non_empty"
                ? extracts !== undefined && Object.keys(extracts).length > 0
                : policy.extracts === "given"
                  ? extracts !== undefined
                  : false;
      if (applyExtracts) {
         at.tier = "extracts";
         try {
            await mz.bindCompiled({ extracts: extracts ?? {} });
         } catch (extractError) {
            if (policy.atomicTiers && result.databaseApplied) {
               await this.putBackDatabaseTier(
                  pkg,
                  policy.database,
                  databaseBefore,
                  extractError,
                  options.context ?? {},
               );
            }
            throw extractError;
         }
      }
      at.tier = undefined;
      return result;
   }

   /**
    * Revert `pkg` to live, both tiers, when either was bound (`wasBound`),
    * and only then say it serves live: the live status is written here,
    * with the tiers. Both tiers go live or neither: an extract tier that
    * fails puts the database tier back. `onDatabaseError`, for a site that
    * must not fail on the database tier (a host's run before it commits):
    * told of a recompile that failed, the extract tier still goes live,
    * and the copy is not said to be live. Says whether the database tier
    * was recompiled.
    */
   async goLive(
      pkg: Package,
      wasBound: boolean,
      onDatabaseError?: (error: unknown) => void,
   ): Promise<boolean> {
      const mz = pkg.materialization();
      if (!wasBound) {
         mz.binding.markServingLive();
         return false;
      }
      const before = mz.boundTables().boundDatabaseEntries();
      let recompiled = true;
      try {
         await pkg.reloadAllModels({});
      } catch (error) {
         if (!onDatabaseError) throw error;
         recompiled = false;
         onDatabaseError(error);
      }
      try {
         await mz.bindCompiled({ extracts: {} });
      } catch (extractError) {
         if (recompiled && !onDatabaseError) {
            await this.putBackDatabaseTier(
               pkg,
               "recompile",
               before,
               extractError,
               {},
            );
         }
         throw extractError;
      }
      if (recompiled) mz.binding.markServingLive();
      return recompiled;
   }

   /** Put the database tier back on `before`, after the extract tier failed. */
   private async putBackDatabaseTier(
      pkg: Package,
      shape: BindPolicy["database"],
      before: FreshnessManifest | undefined,
      extractError: unknown,
      context: Record<string, unknown>,
   ): Promise<void> {
      try {
         if (shape === "bind") {
            const mz = pkg.materialization();
            const entries = before ?? {};
            await mz.bindCompiled({
               database: entries,
               observed: await mz.binding.readDatabaseColumns(entries),
            });
         } else {
            await pkg.reloadAllModels(before ?? {});
         }
      } catch (error) {
         logger.error(
            "Could not put back a package's stored tables after its extracts failed to bind; the new tables serve",
            {
               ...context,
               packageName: pkg.getPackageName(),
               versionId: pkg.getVersionId(),
               extractError: errMessage(extractError),
               error: errMessage(error),
            },
         );
         throw new DatabaseTierBoundError(extractError);
      }
   }
}
