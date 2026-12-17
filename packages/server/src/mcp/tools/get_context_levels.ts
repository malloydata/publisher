// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The levels above a package: a `get_context` call that names no package
 * lists environments, or one environment's packages, so an agent can find
 * data with this one tool. A level with a single choice is entered rather
 * than listed, with a warning, so a server serving one package answers a
 * call with no arguments with that package's sources.
 *
 * The shapes are the hosted retrieval API's (`listing`, `environments`,
 * `packages`, `package_info`), without its organizations and workspaces,
 * which a Publisher does not have.
 *
 * A search needs one package, named in `scopes` or entered because it is the
 * only one. Publisher builds each package's search index on its own, when it
 * is first asked for, so a search across packages would answer from
 * whichever indexes happened to be built, and could not tell "not modelled
 * here" from "not indexed yet". A search that names none, with several in
 * reach, answers with the packages it could have meant, a warning that starts
 * "Search requires a package scope.", and nothing searched.
 *
 * Every listing is alphabetical, ignoring case (compareNamesIgnoringCase).
 */

import { compareNamesIgnoringCase } from "../../compare_text";
import { InvalidArgumentError } from "../../errors";
import type { EnvironmentCatalog } from "../../service/environment_ports";
import { TOOL_RESULT_MAX_CHARS } from "../../constants";
import type { GetContextParams, ScopedParams } from "./get_context_request";
import type { PackageInfo } from "../../retrieval/model/types";
import { oneLineSummary } from "../../retrieval/model/package_entities";
import {
   isServed,
   readPackageCatalog,
   type CatalogEnvironment,
} from "../../retrieval/model/package_catalog";
import { isBuiltinEnvironment } from "../../service/logs/builtin_environment";

export type LevelOutcome =
   /** A listing of environments or packages, answered here. */
   | { kind: "listing"; environment?: string; payload: Record<string, unknown> }
   | { kind: "error"; environment?: string; error: InvalidArgumentError }
   /** A package is named (or entered): search or list it as before. */
   | {
        kind: "scoped";
        params: ScopedParams;
        warnings: string[];
        /**
         * The response carries `package_info`: a listing of one whole
         * package. Built from the package itself (packageInfoOf), so naming
         * one package never reads the rest of the server.
         */
        withPackageInfo?: true;
     };

/** Most names a refusal lists before saying how many more there are. */
const NAMES_IN_FIX = 20;

function names(list: readonly string[]): string {
   const shown = list.slice(0, NAMES_IN_FIX).join(", ");
   return list.length > NAMES_IN_FIX
      ? `${shown}, and ${list.length - NAMES_IN_FIX} more`
      : shown;
}

/**
 * `package_info` for a package, from its own description. One too long to
 * send beside its sources is cut to its one-line summary, and the warning
 * says where the rest is.
 */
export function packageInfoOf(
   environment: string,
   packageName: string,
   description: string | undefined,
): { info: PackageInfo; warning?: string } {
   const info: PackageInfo = { environment, package: packageName };
   if (!description) return { info };
   if (description.length > TOOL_RESULT_MAX_CHARS / 2) {
      const line = oneLineSummary(description);
      return {
         info: { ...info, ...(line ? { one_line_summary: line } : {}) },
         warning: `The package description is ${description.length.toLocaleString("en-US")} characters, too long to send beside its sources, so package_info carries its one-line summary. list_packages returns it in full.`,
      };
   }
   return { info: { ...info, description } };
}

/** What makes the catalog an incomplete view of the server. */
function incompleteness(envs: readonly CatalogEnvironment[]): string[] {
   const out: string[] = [];
   const unreadable = envs.filter((e) => e.error).map((e) => e.name);
   if (unreadable.length > 0) {
      out.push(
         `${unreadable.length === 1 ? "environment" : "environments"} ${names(unreadable)} could not be listed`,
      );
   }
   const loading = envs.flatMap((env) =>
      env.packages.filter((p) => p.loading).map((p) => `${env.name}/${p.name}`),
   );
   if (loading.length > 0) {
      out.push(
         `${names(loading)} ${loading.length === 1 ? "is" : "are"} still loading`,
      );
   }
   return out;
}

/** Warnings for packages a listing leaves out or that serve an old model. */
function healthWarnings(
   envs: readonly CatalogEnvironment[],
   stale: boolean,
   /** `env/package` left out of the stale list: an entered package, whose own stale note the response already carries. */
   except?: string,
): string[] {
   const out: string[] = [];
   for (const env of envs) {
      if (env.error) {
         out.push(
            `Environment ${env.name}'s packages could not be listed: ${env.error}. Its packages are not missing; the read failed.`,
         );
      }
   }
   const failed = envs.flatMap((env) =>
      env.packages
         .filter((p) => !isServed(p) && !p.loading)
         .map((p) => `${env.name}/${p.name}`),
   );
   if (failed.length > 0) {
      out.push(
         `${failed.length === 1 ? "A package" : `${failed.length} packages`} failed to load and ${failed.length === 1 ? "is" : "are"} not listed: ${names(failed)}. list_packages and get_status say why.`,
      );
   }
   const loading = envs.flatMap((env) =>
      env.packages.filter((p) => p.loading).map((p) => `${env.name}/${p.name}`),
   );
   if (loading.length > 0) {
      out.push(
         `${names(loading)} ${loading.length === 1 ? "is" : "are"} still loading and not listed yet. Ask again in a moment.`,
      );
   }
   if (stale) {
      const old = envs.flatMap((env) =>
         env.packages
            .filter((p) => p.stale)
            .map((p) => `${env.name}/${p.name}`)
            .filter((name) => name !== except),
      );
      if (old.length > 0) {
         out.push(
            `${names(old)} ${old.length === 1 ? "serves" : "serve"} the model compiled before a reload that failed, not the files on disk. get_status says why.`,
         );
      }
   }
   return out;
}

/**
 * The longest prefix of `entries` whose JSON fits TOOL_RESULT_MAX_CHARS, the budget
 * every get_context response pages by. A listing is not paged, so the rest
 * are named in a warning instead.
 */
function withinBudget<T>(entries: readonly T[]): T[] {
   let size = 0;
   const kept: T[] = [];
   for (const e of entries) {
      size += JSON.stringify(e).length + 1;
      if (size > TOOL_RESULT_MAX_CHARS && kept.length > 0) break;
      kept.push(e);
   }
   return kept;
}

/**
 * The first warning of a search that named no package: nothing was searched,
 * and the call to make instead. A client tells this answer apart by its
 * shape, `listing: "packages"` on a call that sent `search_targets`, never
 * by this text, which is for the agent to read and may change.
 * `cut`: the package list did not fit in one response, so the package meant
 * may not be in it; the "Returned X of N packages" warning that follows says
 * so in full.
 */
function searchNeedsPackage(
   all: ReadonlyArray<{ environment: string; package: string }>,
   cut: boolean,
   onlyEnvironment: string | undefined,
   namedEnvironment: string | undefined,
   /** The call's `scopes` named these packages, more than one. */
   namedInScopes = false,
): string {
   const [env, pkg] =
      all.length === 1
         ? [all[0].environment, all[0].package]
         : [onlyEnvironment ?? "<environment>", "<package>"];
   const example = `[{"environment": ${JSON.stringify(env)}, "package": ${JSON.stringify(pkg)}}]`;
   const where = namedEnvironment
      ? `environment "${namedEnvironment}"`
      : "this server";
   const count = `${all.length} ${all.length === 1 ? "package" : "packages"}`;
   if (namedInScopes) {
      return `Search requires a package scope. A search covers one package, and scopes named ${count} that this server serves. Call get_context again with the same search_targets and \`scopes\` set to the one that holds the data, e.g. ${example}, and search each other package in a call of its own. Nothing was searched.`;
   }
   return cut
      ? `Search requires a package scope. Call get_context again with the same search_targets and \`scopes\` set to the package that holds the data, e.g. ${example}. Nothing was searched: ${where} serves ${count}, more than fit in this list, so the one you need may not be in it; list_packages names every package.`
      : `Search requires a package scope. Call get_context again with the same search_targets and \`scopes\` set to the package from this list that holds the data, e.g. ${example}. Nothing was searched: ${where} serves ${count}.`;
}

/** The targets a call with none lists: a source's fields, or a package's sources. */
function listingTargets(
   scope: NonNullable<GetContextParams["scopes"]>[number],
): ScopedParams["search_targets"] {
   if (scope.source || scope.entity_name) {
      return (["dimension", "measure", "view", "join"] as const).map(
         (target_type) => ({ target_type }),
      );
   }
   return [{ target_type: "source" as const }];
}

const isWholePackage = (
   scope: NonNullable<GetContextParams["scopes"]>[number],
) => !scope.source && !scope.model_path && !scope.entity_name;

/**
 * Decide what a call is about. A call that names a package goes on as
 * before (with default listing targets when it sends none), and never reads
 * the rest of the server; one that does not is answered with a listing, or
 * enters the only choice there is.
 */
export async function resolveLevel(
   params: GetContextParams,
   environmentStore: EnvironmentCatalog,
): Promise<LevelOutcome> {
   const environment = params.environment?.trim() || undefined;
   const scope = params.scopes?.[0];
   const severalScopes = (params.scopes?.length ?? 0) > 1;

   if (scope && !severalScopes) {
      if (environment && environment !== scope.environment) {
         return {
            kind: "error",
            environment,
            error: new InvalidArgumentError(
               `Invalid environment: "${environment}" contradicts scopes[0].environment "${scope.environment}". Fix: drop \`environment\`, or make the two the same.`,
            ),
         };
      }
      return {
         kind: "scoped",
         params: {
            ...params,
            scopes: params.scopes!,
            search_targets: params.search_targets ?? listingTargets(scope),
         },
         warnings: [],
         ...(!params.search_targets && isWholePackage(scope)
            ? { withPackageInfo: true as const }
            : {}),
      };
   }

   const catalog = await readPackageCatalog(environmentStore, {
      includeLoading: true,
   });
   const served = (env: CatalogEnvironment) =>
      env.packages.filter(isServed).map((p) => p.name);
   const searching = (params.search_targets ?? []).length > 0;
   const ranked = (params.search_targets ?? []).some((t) =>
      Boolean(t.search_text?.trim()),
   );

   /**
    * Enter `env`'s lone package, as if the call had named it. `offset` is
    * kept: a listing of environments or packages is never paged, so an offset
    * can only have come from this package's own results (a page of a search,
    * or of its sources).
    *
    * A search is entered only when the catalog is complete: with an
    * environment that could not be listed, or a package still on its first
    * load, the lone package that loaded may not be the one meant, and a miss
    * there would read as "not modelled". So such a search searches nothing
    * and is answered like one with several packages in reach: with the
    * package that loaded, and warnings naming what is missing. A listing is
    * entered either way, since its warnings say what is missing.
    */
   const enter = (
      env: CatalogEnvironment,
      why: string,
      seen: readonly CatalogEnvironment[],
   ): LevelOutcome => {
      const pkgName = served(env)[0];
      if (ranked && incompleteness(seen).length > 0) {
         return listPackages([env], seen, { unscopedSearch: true });
      }
      const what = ranked
         ? " and searched it"
         : searching
           ? ", and lists what the targets name in it"
           : ", and lists its sources";
      return {
         kind: "scoped",
         params: {
            ...params,
            scopes: [{ environment: env.name, package: pkgName }],
            search_targets: params.search_targets ?? [
               { target_type: "source" },
            ],
         },
         warnings: [
            `${why}, so this call entered ${env.name}/${pkgName}${what}. Name it in scopes from now on.`,
            // A package that failed or is loading would otherwise read as not
            // there: "the only package" is only true of the ones that loaded.
            ...healthWarnings(seen, true, `${env.name}/${pkgName}`),
         ],
         ...(!params.search_targets ? { withPackageInfo: true as const } : {}),
      };
   };

   /** `offset` or `entity_offset` on a listing that is returned whole: refused, not ignored. */
   const refuseOffset = (level: string): LevelOutcome | undefined => {
      const sent = params.offset
         ? "offset"
         : params.entity_offset
           ? "entity_offset"
           : undefined;
      return sent
         ? {
              kind: "error",
              ...(environment ? { environment } : {}),
              error: new InvalidArgumentError(
                 `Invalid ${sent}: a listing of ${level} is not paged; it is returned whole. Fix: drop \`${sent}\`.`,
              ),
           }
         : undefined;
   };

   /**
    * List the packages of `envs`, alphabetically by environment and then
    * package, ignoring case. `report` is the environments whose failures the
    * warnings name: every environment when the call named none, so a failure
    * elsewhere is not hidden behind the one environment that has packages.
    *
    * With `unscopedSearch`, the call was a search that named no package:
    * nothing is searched, and the first warning says to call again with one
    * of these packages in `scopes`.
    */
   const listPackages = (
      envs: readonly CatalogEnvironment[],
      report: readonly CatalogEnvironment[],
      {
         entered,
         unscopedSearch = false,
         namedInScopes = false,
      }: {
         entered?: string;
         unscopedSearch?: boolean;
         namedInScopes?: boolean;
      } = {},
   ): LevelOutcome => {
      // A search names no listing level, so its offset was meant for search
      // results that were never produced; only a listing call is refused.
      const refused = unscopedSearch ? undefined : refuseOffset("packages");
      if (refused) return refused;
      const all = envs
         .flatMap((env) =>
            env.packages.filter(isServed).map((p) => {
               const line = p.description
                  ? oneLineSummary(p.description)
                  : undefined;
               return {
                  environment: env.name,
                  package: p.name,
                  ...(line ? { one_line_summary: line } : {}),
               };
            }),
         )
         .sort(
            (a, b) =>
               compareNamesIgnoringCase(a.environment, b.environment) ||
               compareNamesIgnoringCase(a.package, b.package),
         );
      const packages = withinBudget(all);
      const only = envs.length === 1 ? envs[0].name : undefined;
      const cut = packages.length < all.length;
      const warnings = [
         ...(unscopedSearch
            ? [searchNeedsPackage(all, cut, only, environment, namedInScopes)]
            : []),
         ...(entered ? [entered] : []),
         ...healthWarnings(report, true),
         ...(cut
            ? [
                 `Returned ${packages.length} of ${all.length} packages: the rest do not fit in one response. Name a package in scopes to list its sources, or call list_packages for every package.`,
              ]
            : []),
      ];
      return {
         kind: "listing",
         ...(only ? { environment: only } : {}),
         payload: {
            sources: [],
            listing: "packages",
            packages,
            total_available: all.length,
            returned: packages.length,
            ...(warnings.length > 0 ? { warnings } : {}),
         },
      };
   };

   // Several scopes: a search names one package, so one naming several
   // searches nothing and lists the packages it named, as a search naming
   // none does. A listing, or several entries for one package, is refused.
   if (severalScopes) {
      const named = new Set(
         params.scopes!.map((s) => `${s.environment}\u0000${s.package}`),
      );
      if (!searching || named.size === 1) {
         return {
            kind: "error",
            ...(environment ? { environment } : {}),
            error: new InvalidArgumentError(
               `Invalid scopes: ${searching ? "a search takes one scopes entry for its package" : "a listing takes one scopes entry"}, and this call sends ${params.scopes!.length}. Fix: send one entry, e.g. [{"environment": "<environment>", "package": "<package>"}], narrowed to a model, source or field if you need to.`,
            ),
         };
      }
      // Checked as a single scope is: `environment` must agree with every
      // entry, and a package that is not served here is an error, not a
      // quiet gap in the list.
      const contradicting = environment
         ? params.scopes!.find((s) => s.environment !== environment)
         : undefined;
      if (contradicting) {
         return {
            kind: "error",
            environment,
            error: new InvalidArgumentError(
               `Invalid environment: "${environment}" contradicts scopes[${params.scopes!.indexOf(contradicting)}].environment "${contradicting.environment}". Fix: drop \`environment\`, or make the two the same.`,
            ),
         };
      }
      const unknown = params.scopes!.filter((s) => {
         const env = catalog.find((e) => e.name === s.environment);
         // An environment whose packages could not be read may hold it; its
         // warning says so.
         if (env?.error) return false;
         return !env?.packages.some((p) => p.name === s.package);
      });
      if (unknown.length > 0) {
         return {
            kind: "error",
            ...(environment ? { environment } : {}),
            error: new InvalidArgumentError(
               `Invalid scopes: ${names(unknown.map((s) => `${s.environment}/${s.package}`))} ${unknown.length === 1 ? "is" : "are"} not served here. Fix: send one entry naming a package list_packages lists, e.g. [{"environment": "<environment>", "package": "<package>"}].`,
            ),
         };
      }
      // One scope naming a package that failed or is still loading is an
      // error, so several naming only such packages are one too, rather
      // than an empty list.
      const why = params.scopes!.map((s) => {
         const env = catalog.find((e) => e.name === s.environment)!;
         if (env.error)
            return `${s.environment}/${s.package}'s environment could not be read`;
         const p = env.packages.find((x) => x.name === s.package)!;
         if (isServed(p)) return undefined;
         return `${s.environment}/${s.package} ${p.loading ? "is still loading" : "failed to load"}`;
      });
      if (why.every((w) => w !== undefined)) {
         return {
            kind: "error",
            ...(environment ? { environment } : {}),
            error: new InvalidArgumentError(
               `Invalid scopes: no package these scopes name is serving: ${why.join("; ")}. list_packages and get_status say why. Fix: name one package list_packages lists as loaded, e.g. [{"environment": "<environment>", "package": "<package>"}].`,
            ),
         };
      }
      // Every named package's environment, failed and loading packages
      // included, so the warnings say why one is not listed.
      const envs = catalog
         .map((env) => ({
            ...env,
            packages: env.packages.filter((p) =>
               named.has(`${env.name}\u0000${p.name}`),
            ),
         }))
         .filter(
            (env) =>
               env.packages.length > 0 ||
               (env.error !== undefined &&
                  params.scopes!.some((s) => s.environment === env.name)),
         );
      return listPackages(envs, envs, {
         unscopedSearch: true,
         namedInScopes: true,
      });
   }

   if (environment) {
      const env = catalog.find((e) => e.name === environment);
      if (!env) {
         return {
            kind: "error",
            environment,
            error: new InvalidArgumentError(
               `Invalid environment: "${environment}" is not served here. Fix: use one of ${names(catalog.map((e) => e.name)) || "(none: this server serves no environment)"}, or omit environment to list them.`,
            ),
         };
      }
      const pkgs = served(env);
      if (pkgs.length === 1) {
         return enter(env, `${env.name} serves one package`, [env]);
      }
      if (searching) {
         if (pkgs.length > 1) {
            return listPackages([env], [env], { unscopedSearch: true });
         }
         const why = env.error
            ? `its packages could not be listed: ${env.error}`
            : env.packages.some((p) => p.loading)
              ? "its packages are still loading"
              : "it serves no package that loaded";
         return {
            kind: "error",
            environment,
            error: new InvalidArgumentError(
               `A search needs one package, and environment "${env.name}" has none to search: ${why}. Fix: call get_status or list_packages for load errors, or search another environment.`,
            ),
         };
      }
      return listPackages([env], [env]);
   }

   const withPackages = catalog.filter((e) => served(e).length > 0);
   // The built-in logs environment is the server's record of itself, not
   // data it was set up to serve, so it never stops the one environment or
   // package that is from being entered. It is still listed.
   const dataEnvironments = withPackages.filter(
      (e) => !isBuiltinEnvironment(e.name),
   );
   const choices =
      dataEnvironments.length > 0 ? dataEnvironments : withPackages;
   const total = choices.reduce((n, e) => n + served(e).length, 0);
   if (total === 1) {
      return enter(choices[0], "This server serves one package", catalog);
   }
   if (searching) {
      if (total === 0) {
         return {
            kind: "error",
            error: new InvalidArgumentError(
               "A search needs one package, and this server serves none. Fix: call get_status for load errors, or list_packages.",
            ),
         };
      }
      return listPackages(withPackages, catalog, { unscopedSearch: true });
   }
   if (choices.length === 1) {
      const env = choices[0];
      return listPackages([env], catalog, {
         entered: `Only environment ${env.name} has packages that loaded, so this lists its packages. Name it in environment from now on.`,
      });
   }

   const refused = refuseOffset("environments");
   if (refused) return refused;
   const environments = withPackages
      .map((e) => ({
         environment: e.name,
         packages: served(e).length,
      }))
      .sort((a, b) => compareNamesIgnoringCase(a.environment, b.environment));
   const warnings = healthWarnings(catalog, false);
   if (environments.length === 0 && warnings.length === 0) {
      warnings.push(
         "This server serves no packages. Call get_status: an emptyReason or loadErrors there says why.",
      );
   }
   return {
      kind: "listing",
      payload: {
         sources: [],
         listing: "environments",
         environments,
         total_available: environments.length,
         returned: environments.length,
         ...(warnings.length > 0 ? { warnings } : {}),
      },
   };
}
