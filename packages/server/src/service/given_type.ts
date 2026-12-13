// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A given's declared type: how the wire spells it and whether it holds a
 * list. A leaf module, so the gate grammar reads arity without importing the
 * given surface.
 */

/** Malloy's public `Given.type` (a `GivenTypeDef`, which the package root does not export). */
export interface GivenType {
   type: string;
   filterType?: string;
   /** Present when `type` is `array`; carries the element's own type def. */
   elementTypeDef?: { type: string };
}

/**
 * A given's declared type as the wire spells it: `filter<T>`, `<element>[]`
 * for a list, or bare `array` when the element type has no name, else the
 * type's own name. Read from Malloy's public `Given.type`.
 */
export function renderGivenType(type: GivenType): string {
   return type.type === "filter expression"
      ? `filter<${type.filterType}>`
      : type.type === "array" && type.elementTypeDef?.type
        ? `${type.elementTypeDef.type}[]`
        : type.type;
}

/** Whether a given holds a list of values (`in`, not `=`), from Malloy's public `Given.type`. */
export function givenTypeIsList(type: GivenType): boolean {
   return type.type === "array";
}

/**
 * {@link givenTypeIsList} for a type that arrives as its wire spelling
 * ({@link renderGivenType}), as a model's given surface carries it once it
 * has crossed from the package-load worker: `<element>[]` or bare `array`.
 */
export function renderedGivenTypeIsList(rendered: string): boolean {
   return rendered === "array" || rendered.endsWith("[]");
}
