// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An access rule written inside another annotation. An annotation runs to
 * the end of its line, and a `#|` block to its closing `|#`, so in
 * `#(doc) Orders. #(authorize) false` the rule is part of the description.
 *
 * Text may also name a rule on purpose ("see the #(authorize) tag"), so only
 * one that would work on a line of its own is reported: what follows it, up
 * to the next route or the end of the line, is a payload its reader accepts.
 * `#(secure)` takes none, so it must also open a sentence or a line. A rule
 * in backticks, in quotes or in a fenced code block is a mention.
 */

import {
   PUBLISHER_ROUTES,
   readRouteList,
   type AnnotationFinding,
} from "../core/annotations/annotation_reader";
import type { PlacedNote } from "../core/annotations/annotation_placement";
import { isGateBody } from "../governance/authorize";

/** The code of a finding for an access rule inside another annotation's text. */
export const ANNOTATION_RULE_IN_TEXT_CODE = "annotation-rule-in-text";

/** Where each rule is written, for the message; a route not here is not looked for. */
const ABOVE: Record<string, string> = {
   authorize: "the source",
   access_filter: "the source",
   carries: "the source or the join",
   classification: "the field it classifies",
   secure: "the given",
};

const ROUTES = Object.keys(ABOVE)
   .filter((route) => route in PUBLISHER_ROUTES)
   .join("|");
/** A rule after a space or at the start of a line. */
const RULE = new RegExp(`(^|\\s)(##?\\((${ROUTES})\\))(?=\\s|$)`, "g");
/** The next route on the line, which ends a rule's payload. */
const NEXT_ROUTE = /\s##?[|(@"]/;
const FENCE = /^\s*(```|~~~)/;
/** What a sentence, or an annotation's own route or payload, ends with. */
const ENDS = /[.!?:;)"\]]$/;

/** Whether `payload` is one the reader of `route` accepts. */
function works(route: string, payload: string): boolean {
   if (route === "secure") return payload === "";
   if (route === "classification" || route === "carries") {
      const { values, malformed } = readRouteList(route, payload, {
         list: route === "carries" ? "required" : "optional",
      });
      return malformed === undefined && values.length > 0;
   }
   return isGateBody(payload, route);
}

/** `line` with each backticked or quoted span that holds a `#` blanked, offsets kept. */
function withoutMentions(line: string): string {
   return line.replace(/`[^`]*`|"[^"]*"/g, (span) =>
      span.includes("#") ? "~".repeat(span.length) : span,
   );
}

/** Each working rule inside `text`, past the annotation's own route. */
function rulesInside(
   text: string,
): { route: string; written: string; line: number }[] {
   if (text.lastIndexOf("#(") <= 0) return [];
   const found: { route: string; written: string; line: number }[] = [];
   let fenced = false;
   for (const [line, raw] of text.split(/\r?\n/).entries()) {
      if (FENCE.test(raw)) {
         fenced = !fenced;
         continue;
      }
      if (fenced) continue;
      const read = withoutMentions(raw);
      for (const match of read.matchAll(RULE)) {
         const start = match.index + match[1].length;
         if (line === 0 && raw.slice(0, start).trim() === "") continue;
         const route = match[3];
         const rest = raw.slice(start + match[2].length);
         const next = rest.search(NEXT_ROUTE);
         const payload = (next < 0 ? rest : rest.slice(0, next)).trim();
         if (!works(route, payload)) continue;
         const before = raw.slice(0, start).trimEnd();
         if (route === "secure" && before !== "" && !ENDS.test(before))
            continue;
         found.push({ route, written: `${match[2]} ${payload}`.trim(), line });
      }
   }
   return found;
}

/** The warning for each access rule written inside one of `notes`. */
export function ruleInTextFindings(
   notes: readonly (PlacedNote & { subject?: string })[],
): AnnotationFinding[] {
   return notes.flatMap((note) =>
      rulesInside(note.text.trimStart()).map(({ route, written, line }) => ({
         route,
         outcome: "unservable" as const,
         code: ANNOTATION_RULE_IN_TEXT_CODE,
         message:
            `\`${written}\` is written inside another annotation, where it is ` +
            "part of the text and is not read",
         rewrite:
            `put it on a line of its own above ${ABOVE[route]}, or in ` +
            "backticks if the text only names it",
         ...(note.subject ? { subject: note.subject } : {}),
         ...(note.at
            ? {
                 at:
                    line === 0
                       ? note.at
                       : {
                            url: note.at.url,
                            range: {
                               start: {
                                  line: note.at.range.start.line + line,
                                  character: 0,
                               },
                               end: {
                                  line: note.at.range.start.line + line,
                                  character: 0,
                               },
                            },
                         },
              }
            : {}),
      })),
   );
}
