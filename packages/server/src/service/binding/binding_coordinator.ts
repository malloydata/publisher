// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one writer of what a loaded copy serves: both tiers, in one commit,
 * and its binding status (bound, live, `bind_failed`). Every bind site asks
 * it, under its own row of {@link BIND_POLICY}, whether to skip, to check
 * the plan first, and to apply a source's two tiers: the database tables
 * the models compile over (`Package.reloadAllModels`, or a bind over the
 * models that serve) and the extract generations in a storage destination
 * (`PackageMaterialization.bindCompiled`). Both go in one
 * `BindingLifecycle` commit, which moves both or neither. No other code in
 * the environment moves either tier or writes the status
 * (`reload_all_models_callers_ratchet.spec.ts`).
 *
 * The caller holds the lock of the copy's package or version.
 */
import { logger } from "../../logger";
import { externalEnv } from "../../settings/external";
import type { Package } from "../package";
import { simulationActive } from "../simulation";
import { BIND_POLICY, type BindPolicy, type BindSite } from "./bind_policy";
import type { BindingSource } from "./binding_sources";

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
   /**
    * Filled with the step under way: `database` while the models recompile,
    * `commit` once both tiers commit, so a caller can say which failed.
    */
   at?: { tier?: "database" | "commit" };
}

/** Whether a source handed to a row of another kind throws: under test only. */
const strictSourceKinds = externalEnv("NODE_ENV") === "test";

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
    * Apply `source` to `pkg` in the shape `site`'s row gives, unless a guard
    * of the row skips it: both tiers in one commit, which moves both or
    * neither (a row that is not atomic applies the database tier, then the
    * extract tier).
    */
   async apply(
      pkg: Package,
      site: BindSite,
      source: BindingSource,
      options: ApplyOptions = {},
   ): Promise<TierApply> {
      const policy = BIND_POLICY[site];
      this.checkSourceKind(site, policy, source);
      // The row's guards hold however the site reached here.
      const skipped = this.skip(pkg, site);
      if (skipped !== undefined) {
         return { skipped, databaseApplied: false, recompiled: false };
      }
      const mz = pkg.materialization();
      const at = options.at ?? {};
      const result: TierApply = { databaseApplied: false, recompiled: false };
      const { database, extracts } = source.entries;
      const hasExtracts =
         extracts !== undefined && Object.keys(extracts).length > 0;
      const applyExtracts =
         policy.extracts === "always" ||
         (policy.extracts === "changed" &&
            (hasExtracts || mz.hasBoundExtractEntries())) ||
         (policy.extracts === "non_empty" && hasExtracts) ||
         (policy.extracts === "given" && extracts !== undefined);
      // The extract tier this commit binds, if it binds one.
      const extractTier = applyExtracts ? (extracts ?? {}) : undefined;
      const together = policy.atomicTiers && extractTier !== undefined;
      at.tier = "database";
      if (database !== undefined && policy.database === "recompile") {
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
               ...(hold !== undefined ? { refuseTransientlyUnread: hold } : {}),
               ...(together ? { extracts: extractTier } : {}),
               onCommit: () => {
                  at.tier = "commit";
               },
            });
            if (together) {
               at.tier = undefined;
               return result;
            }
         }
      } else if (database !== undefined && policy.database === "bind") {
         if (Object.keys(database).length > 0) {
            result.databaseApplied = true;
            const observed = await mz.binding.readDatabaseColumns(database);
            at.tier = "commit";
            await mz.bindCompiled({
               database,
               observed,
               ...(together ? { extracts: extractTier } : {}),
            });
            if (together) {
               at.tier = undefined;
               return result;
            }
         }
      }
      if (extractTier !== undefined) {
         at.tier = "commit";
         await mz.bindCompiled({ extracts: extractTier });
      }
      at.tier = undefined;
      return result;
   }

   /**
    * Revert `pkg` to live, both tiers in one commit, when either was bound
    * (`wasBound`), and then say it serves live. `onDatabaseError`, for the
    * one site that is not atomic (markVersionHostOwned): told of a revert
    * that failed, after which the extract tier goes live on its own, so a
    * version a host now owns serves none of this server's extracts; the
    * copy is not said to be live. Says whether the database tier went live.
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
      try {
         await pkg.reloadAllModels({}, { extracts: {} });
      } catch (error) {
         if (!onDatabaseError) throw error;
         onDatabaseError(error);
         await mz.bindCompiled({ extracts: {} });
         return false;
      }
      mz.binding.markServingLive();
      return true;
   }

   /** `pkg` serves the host manifest at `uri`: its status, and the bind's key when one is given. */
   markBound(
      pkg: Package,
      uri: string,
      digest: string | undefined,
      bindKey?: string,
   ): void {
      pkg.materialization().markManifestBound(uri, digest);
      if (bindKey !== undefined) {
         pkg.materialization().binding.recordManifestBound(bindKey);
      }
   }

   /** `pkg`'s manifest did not bind: it serves what it served, reported `bind_failed`. */
   markBindFailed(pkg: Package): void {
      pkg.materialization().binding.markManifestBindFailed();
   }

   /** Simulation left `pkg`'s manifest unbound: it serves live, and says why. */
   markSkippedUnderSimulation(pkg: Package): void {
      pkg.materialization().markManifestSkippedUnderSimulation();
   }

   /** A source handed to a row of another kind is a wiring mistake: thrown under test, logged otherwise. */
   private checkSourceKind(
      site: BindSite,
      policy: BindPolicy,
      source: BindingSource,
   ): void {
      if (source.kind === policy.source) return;
      const message = `Bind site ${site} applies ${policy.source} entries, not ${source.kind}`;
      if (strictSourceKinds) throw new Error(message);
      logger.error(message, {
         site,
         expected: policy.source,
         got: source.kind,
      });
   }
}
