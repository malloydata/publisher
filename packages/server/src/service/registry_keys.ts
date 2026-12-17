// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The keys of the domain registries (docs/design/server-domain.md §1.2,
 * SD-K-D2): the server's environments and each environment's packages. Each is
 * a branded string made only by its codec, so a registry cannot be read or
 * written with a name that skipped it.
 *
 * Both codecs keep the name as spelled in 0.27.0. Environments are not folded
 * because config deliberately loads case-variant environments (config.ts,
 * warnOnCaseVariantEnvironments); that is revisited with the 0.28.0 breaking
 * set. Packages are not folded until SD-A6 adds the case-variant refusal, which
 * switches {@link packageKeyOf} alone. Hashed names never read a key: they
 * keep the spelled name (rule 7).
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

/** The registry key of a package named `name`: the name as spelled (SD-A6 folds it). */
export function packageKeyOf(name: string): PackageKey {
   return name as PackageKey;
}
