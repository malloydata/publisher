// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Source identity: the one place that reads, writes and compares a
 * `sourceID` (`<declared name>@<file URL>`, as Malloy writes a compiled
 * source's `sourceID`, `extends` and `referenceID`). Shaped like the Malloy
 * API that would replace it; no other file splits one on `@` or builds one
 * by template (`source_identity_ratchet.spec.ts` holds that).
 */

/**
 * `name@url` split into its parts. Undefined for anything else.
 *
 * Anchored on the URL's scheme, so a `@` in the name (a backquoted
 * `` `a@b` ``) or in the URL's path (`/x/@scope/pkg/`, `/x/@scope:pkg/`)
 * splits where the URL starts, and a name may hold any character, a newline
 * among them. A hierarchical URL (`scheme://`) is matched first, since a path
 * segment can read as `@scheme:`; an opaque one (`urn:x`) only when there is
 * none.
 */
// MALLOY-GAP(unfiled): parseSourceID / mkSourceID export
export function parseSourceID(
   id: unknown,
): { name: string; url: string } | undefined {
   if (typeof id !== "string") return undefined;
   const match =
      /^([\s\S]+?)@([a-z][a-z0-9+.-]*:\/\/[\s\S]*)$/i.exec(id) ??
      /^([\s\S]+)@([a-z][a-z0-9+.-]*:[\s\S]*)$/i.exec(id);
   return match ? { name: match[1], url: match[2] } : undefined;
}

/**
 * Every way `id` reads as `name@<package-relative path>` (the second form
 * {@link mkSourceID} writes), first split first: a name or a path may hold
 * `@`, so a caller looks each one up until one is known.
 */
export function relativeSourceIDSplits(
   id: string,
): { name: string; url: string }[] {
   const out: { name: string; url: string }[] = [];
   // From the second character: a name is never empty, and may start with `@`.
   for (let i = id.indexOf("@", 1); i > 0; i = id.indexOf("@", i + 1)) {
      out.push({ name: id.slice(0, i), url: id.slice(i + 1) });
   }
   return out;
}

/**
 * The sourceID Malloy writes for `name` declared in `url`: `name@url`.
 * `url` may also be a package-relative path (`models/m.malloy`), which
 * Publisher uses for keys that must not depend on the checkout.
 */
// MALLOY-GAP(unfiled): parseSourceID / mkSourceID export
export function mkSourceID(name: string, url: string): string {
   return `${name}@${url}`;
}

/**
 * The name part of `id` when it is `<name>@<url>` for this exact `url`;
 * undefined when `id` names another file. The name may be empty.
 */
// MALLOY-GAP(unfiled): parseSourceID / mkSourceID export
export function sourceNameIn(id: string, url: string): string | undefined {
   const suffix = `@${url}`;
   return id.endsWith(suffix) ? id.slice(0, -suffix.length) : undefined;
}

/**
 * An id with no URL scheme after its `@` split at its first `@`: a
 * package-relative id (`name@models/m.malloy`), or Malloy's `name@unknown`
 * for a source with no file. Undefined when it holds no `@`.
 */
// MALLOY-GAP(unfiled): parseSourceID / mkSourceID export
export function parseRelativeSourceID(
   id: string,
): { name: string; file: string } | undefined {
   const at = id.indexOf("@");
   return at < 0
      ? undefined
      : { name: id.slice(0, at), file: id.slice(at + 1) };
}

/**
 * Whether `id` is a sourceID for a source declared as `name`: `name@` and
 * then the whole URL, so `a@b@file:///m.malloy` is `a@b`, never `a`; an id
 * with no URL (`name@unknown`, `name@m.malloy`) by its prefix.
 */
// MALLOY-GAP(unfiled): parseSourceID / mkSourceID export
export function sourceIDNamed(id: string, name: string): boolean {
   if (!id.startsWith(`${name}@`)) return false;
   // An id with no URL matches by its prefix. A URL id matches only when what
   // follows `name@` reads as a whole URL: `a@b@file:///m.malloy` is not `a`,
   // and `x@http://y@file:///m.malloy` is `x@http://y` (and, since the string
   // alone cannot tell, also `x` at `http://y@file:///m.malloy`).
   return !parseSourceID(id) || URL.canParse(id.slice(name.length + 1));
}
