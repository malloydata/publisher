// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `name@url` split into its parts, as Malloy writes a compiled source's
 * `sourceID`, `extends` and `referenceID`. Undefined for anything else.
 *
 * Anchored on the URL's scheme, so a `@` in the name (a backquoted
 * `` `a@b` ``) or in the URL's path (`/x/@scope/pkg/`, `/x/@scope:pkg/`)
 * splits where the URL starts, and a name may hold any character, a newline
 * among them. A hierarchical URL (`scheme://`) is matched first, since a path
 * segment can read as `@scheme:`; an opaque one (`urn:x`) only when there is
 * none. The one reader of a sourceID: never split one on `@` by hand.
 */
export function parseSourceID(
   id: unknown,
): { name: string; url: string } | undefined {
   if (typeof id !== "string") return undefined;
   const match =
      /^([\s\S]+?)@([a-z][a-z0-9+.-]*:\/\/[\s\S]*)$/i.exec(id) ??
      /^([\s\S]+)@([a-z][a-z0-9+.-]*:[\s\S]*)$/i.exec(id);
   return match ? { name: match[1], url: match[2] } : undefined;
}
