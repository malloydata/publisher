// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

let make: ((environment: object) => object) | undefined;

/** Specs only: what holds the packages of an environment that nobody gave a holder. */
export function setHolderForSpecs(to: typeof make): void {
   make = to;
}

/** A `VersionHolder` for this `Environment`, in a spec; else none. */
export const holderForSpecs = (environment: object): object | undefined =>
   make?.(environment);
