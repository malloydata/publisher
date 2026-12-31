// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Containment for the served copy: a compile failure in one re-root costs
 * that source alone, not every source of the model.
 *
 * The served copy is one compiled model per author model, so a problem in one
 * re-rooted declaration would otherwise fail the whole compile and send every
 * stored source in the model live. Each applied re-root's own text (its
 * `type:` and its re-rooted declaration, {@link ServedCopySpan}) is the only
 * text the served copy changes, and the author's text compiles live, so a
 * problem placed in one is that re-root's. The serve side drops that re-root
 * (the source then answers live, with a coded reason) and compiles the rest
 * again.
 *
 * The build companion does the same for build copies and generated files
 * (`compileContained` in plan/materialize_compile.ts): trace a compile
 * problem's place to the source whose generated text it is in, refuse that
 * source, compile again. This module is the served copy's half, keyed on the
 * spans {@link buildServedCopy} reports; it is kept free of the serve class so
 * any other served-copy writer (a v1 source's re-root) can trace its own
 * failures with it.
 */

import { MalloyError } from "@malloydata/malloy";
import { textOffset } from "../../core/text_span";
import { overlayKey } from "../../core/overlay_key";
import type { ServedCopySpan } from "./served_copy";

interface ProblemLike {
   code?: string;
   message?: string;
   severity?: string;
   at?: {
      url?: string;
      range?: { start: { line: number; character: number } };
   };
}

/** A compile failure's error-severity problems, or undefined for a non-Malloy error. */
function errorProblems(error: unknown): ProblemLike[] | undefined {
   if (!(error instanceof MalloyError)) return undefined;
   return (error.problems as ProblemLike[]).filter(
      (p) => (p.severity ?? "error") === "error",
   );
}

/** A re-root a compile failure is traced to, by file and source name. */
interface FailingReroot {
   url: string;
   sourceName: string;
   /** The first traced problem's message, for the log and the warning. */
   message: string;
}

/** `url\0sourceName`, the key a re-root is known by across passes. */
export function rerootKey(url: string, sourceName: string): string {
   return `${overlayKey(url)}\u0000${sourceName}`;
}

/**
 * The re-roots a served copy's compile failure is in: each whose own text
 * (its `type:` or its re-rooted declaration) holds a problem. `files` is
 * the text each file compiled with, by URL; `spans` is where
 * each re-root lies in it. Empty when no problem can be placed in one: the
 * failure is then the caller's to handle as before (a problem in the
 * author's own text, outside every re-root, is not one source's).
 */
export function failingReroots(
   error: unknown,
   files: ReadonlyMap<string, string>,
   spans: ReadonlyMap<string, readonly ServedCopySpan[]>,
): FailingReroot[] {
   const problems = errorProblems(error);
   if (!problems) return [];
   const textOf = new Map([...files].map(([u, t]) => [overlayKey(u), t]));
   const spansOf = new Map([...spans].map(([u, s]) => [overlayKey(u), s]));
   const urlOf = new Map([...spans.keys()].map((u) => [overlayKey(u), u]));
   const placed = problems.flatMap((p) => {
      const url = p.at?.url;
      const start = p.at?.range?.start;
      if (typeof url !== "string" || !start) return [];
      const key = overlayKey(url);
      const text = textOf.get(key);
      const list = spansOf.get(key);
      if (text === undefined || !list) return [];
      const offset = textOffset(text, start);
      if (offset === undefined) return [];
      const span = list.find(
         (s) =>
            (offset >= s.declaration.start && offset < s.declaration.end) ||
            (offset >= s.type.start && offset < s.type.end),
      );
      if (!span) return [];
      return [
         {
            url: urlOf.get(key) as string,
            span,
            code: p.code,
            message: (p as { message?: unknown }).message,
         },
      ];
   });
   const out = new Map<string, FailingReroot>();
   for (const p of placed) {
      const key = rerootKey(p.url, p.span.sourceName);
      if (out.has(key)) continue;
      out.set(key, {
         url: p.url,
         sourceName: p.span.sourceName,
         message:
            typeof p.message === "string"
               ? p.message.split("\n")[0]
               : "does not compile",
      });
   }
   return [...out.values()];
}
