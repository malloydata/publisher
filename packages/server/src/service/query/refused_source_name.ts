// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the answer to a refused query calls the source that refused it. The
 * name of a stored table's source is for the server's log; an answer gives the
 * name of a source of the model that discovery lists for the caller, as the
 * path report does.
 */

/** What the discovery surface says of a model's names. */
export interface DiscoverySurface {
   /** Its names, or undefined when everything is listed. */
   publishedNames(): Set<string> | undefined;
   admitsSourceByName(name: string): boolean;
}

/** Whether the caller may see a source by this name (the discovery surface). */
export function sourceVisibility(
   surface: DiscoverySurface,
   includeHidden: boolean,
): (name: string) => boolean {
   if (includeHidden) return () => true;
   const published = surface.publishedNames();
   return (name) =>
      (published === undefined || published.has(name)) &&
      surface.admitsSourceByName(name);
}

/**
 * Whether the model has a source by this name. A stored view, query or rollup
 * is held under a generated name, which is none.
 */
export function namesSource(
   modelDef: { contents?: Record<string, unknown> } | undefined,
   name: string,
): boolean {
   const { contents } = modelDef ?? {};
   if (!contents || !Object.hasOwn(contents, name)) return false;
   return (contents[name] as { type?: unknown }).type !== "query";
}

/**
 * `refused`, the source that cannot answer, when the caller may see it, else
 * the source that they queried. Undefined when they may see neither: the
 * answer then says "This query".
 */
export function refusedSourceName(
   refused: string | undefined,
   queried: string | undefined,
   isVisible: (name: string) => boolean,
): string | undefined {
   return [refused, queried].find(
      (name) => name !== undefined && isVisible(name),
   );
}
