// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The keys of the domain registries (docs/design/server-domain.md §1.2,
 * SD-K-D2): the server's environments and each environment's packages. Each is
 * a branded string made only by its codec, so a registry cannot be read or
 * written with a name that skipped it.
 *
 * Environments keep the name as spelled (SD-Q1). Since 0.29.0 a config
 * declaring two that differ only in case fails the boot, and a create or a
 * first load of a case variant is refused (ENVIRONMENT_NAME_CASE_CONFLICT),
 * but a store written by an earlier release may still hold such a
 * pair, so folding would merge two served environments. Packages are keyed by the folded name (SD-A6): a package's folder is
 * named after it and folds on macOS and Windows, so two names that differ
 * only in case are one package, and a publish of the second is refused.
 * Display keeps the case, on the copy and the node; a registry read checks
 * the spelling, so a request in another case does not find the package.
 * Hashed names never read a key: they keep the spelled name (rule 7).
 */

declare const brand: unique symbol;
type Brand<T, B extends string> = T & { readonly [brand]: B };

/** An environment's key in the server's registry. */
export type EnvironmentKey = Brand<string, "EnvironmentKey">;
/** A package's key in its environment's registry. */
export type PackageKey = Brand<string, "PackageKey">;

/** The registry key of an environment named `name`: the name as spelled. */
export function environmentKeyOf(name: string): EnvironmentKey {
   return name as EnvironmentKey;
}

/**
 * The registry key of a package named `name`: the name folded to lower case
 * (SD-A6). Names are ASCII (SAFE_NAME_RE), so lower case is the whole fold.
 * The package's locks are fields of its node under this key (SD-Q14).
 */
export function packageKeyOf(name: string): PackageKey {
   return name.toLowerCase() as PackageKey;
}
