// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which route an annotation is on, read as Malloy reads its prefix.
 *
 * Malloy exports this as `routeOf` / `payloadOf`, but only from its main
 * entry, which is the whole compiler: a static import of it would put the
 * compiler in every bundle that reads a pill or a doc line. This is the same
 * rule (`parsePrefix` in Malloy's `lang/annotation-prefix`), held to it by
 * `scripts/annotation-routes.spec.ts`, which runs both over one corpus.
 *
 * The prefix runs from the `#` to the first whitespace. After `#` or `##`
 * and an optional block `|`, an empty rest is route `""` (a MOTLY tag), a
 * bracketed rest (`(x)`, `[x]`, `{x}`, `<x>`) is route `x`, and a rest of
 * punctuation alone (`@`, `!`, `"`) is that sigil route. Anything else (a
 * glued `#(x)y`, a bare `#word`) is malformed, on no route.
 */

const CLOSE_OF: Readonly<Record<string, string>> = {
   "(": ")",
   "<": ">",
   "[": "]",
   "{": "}",
};
const BRACKETS = new Set(["(", ")", "<", ">", "[", "]", "{", "}"]);
const WORDISH = /[\p{L}\p{N}_]/u;

function parsePrefix(text: string): {
   route: string | undefined;
   contentIndex: number;
} {
   const boundary = text.search(/[ \t\r\n]/);
   const prefix = boundary === -1 ? text : text.slice(0, boundary);
   const contentIndex = boundary === -1 ? text.length : boundary + 1;
   const sigil = /^(#{1,2})(\|?)/.exec(prefix);
   if (!sigil) return { route: undefined, contentIndex };
   const routing = prefix.slice(sigil[0].length);
   if (routing === "") return { route: "", contentIndex };
   const close = CLOSE_OF[routing[0]];
   if (close !== undefined) {
      const closeIdx = routing.indexOf(close, 1);
      const malformed =
         closeIdx === -1 || closeIdx !== routing.length - 1 || closeIdx === 1;
      return {
         route: malformed ? undefined : routing.slice(1, closeIdx),
         contentIndex,
      };
   }
   const punct = [...routing].every(
      (c) => !WORDISH.test(c) && !BRACKETS.has(c),
   );
   return { route: punct ? routing : undefined, contentIndex };
}

/** The route a note is on (`""` for a MOTLY tag), or `undefined` when its prefix is malformed. */
export function routeOfNote(text: string): string | undefined {
   return parsePrefix(text.trimStart()).route;
}

/** A note's payload: everything after its prefix and the one separator. */
export function payloadOfNote(text: string): string {
   const trimmed = text.trimStart();
   return trimmed.slice(parsePrefix(trimmed).contentIndex);
}

/**
 * A note's route and payload as Publisher reads a prose note: Malloy's route,
 * else a prefix glued to its payload (`#(doc)Orders`, `#"Orders`), which
 * Publisher's doc readers have always read though Malloy routes it nowhere.
 */
export function readProseNote(
   text: string,
): { route: string; payload: string } | undefined {
   const trimmed = text.trimStart();
   const route = routeOfNote(trimmed);
   if (route !== undefined) return { route, payload: payloadOfNote(trimmed) };
   const glued = /^##?\((\w+)\)(?=\S)([\s\S]*)$/.exec(trimmed);
   if (glued) return { route: glued[1], payload: glued[2] };
   const docString = /^##?"(?=[^\s"])([\s\S]*)$/.exec(trimmed);
   if (docString) return { route: '"', payload: docString[1] };
   return undefined;
}

/** The closer of the block note `line` opens (`|#` for `#|`, `|##` for `##|`), or undefined when it opens none. */
export function blockNoteCloser(line: string): "|#" | "|##" | undefined {
   const opener = /^\s*(##?)\|/.exec(line);
   if (!opener) return undefined;
   return opener[1] === "##" ? "|##" : "|#";
}

/** A parsed tag's node: what a group read walks. */
interface TagNode {
   has(...path: string[]): boolean;
   entries(): Iterable<[string, TagNode]>;
}

/** A tag reader: a parsed tag, or a narrower stand-in with only `tag()`. */
interface TagReader<T> {
   tag(...path: string[]): T | undefined;
   has?(...path: string[]): boolean;
   entries?(): Iterable<[string, unknown]>;
}

/** Whether `path` is set on `tag`, or a key below it is. */
function writesPath(tag: TagNode, path: readonly string[]): boolean {
   if (tag.has(...path)) return true;
   return [...(nodeAt(tag, path)?.entries() ?? [])].some(([key]) =>
      writesPath(tag, [...path, key]),
   );
}

/** The node at `path`, deleted or not. */
function nodeAt(tag: TagNode, path: readonly string[]): TagNode | undefined {
   let node: TagNode | undefined = tag;
   for (const key of path) {
      node = [...(node?.entries() ?? [])].find(([k]) => k === key)?.[1];
   }
   return node;
}

/**
 * The group at `path` of a parsed tag (`# drill`, `## artifact`), as Malloy
 * applies it: present when it is set or a key below it is, so a `# drill`
 * deleted and then written into (`# -drill`, `# drill.to="b"`) is read, as
 * the server reads it (`routeGroup` in annotation_reader.ts; the server's
 * `annotation_key_deletion.spec.ts` holds the two to one rule).
 * `tag.tag()` answers nothing for such a group. A stand-in with no
 * `entries()` (a test's) is read through its `tag()`.
 */
export function routeGroup<T>(
   tag: TagReader<T> | undefined,
   ...path: string[]
): T | undefined {
   if (!tag) return undefined;
   if (typeof tag.has !== "function" || typeof tag.entries !== "function") {
      return tag.tag(...path);
   }
   const node = tag as unknown as TagNode;
   return writesPath(node, path) ? (nodeAt(node, path) as T) : undefined;
}
