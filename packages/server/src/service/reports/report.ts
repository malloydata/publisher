// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What makes a file a report, and which layout it has (`docs/reports-design.md`
 * §1, §2). One rule for the whole server: discovery, the lint, the compile
 * check and the write path all read it from here, so none of them can
 * disagree about a file.
 *
 * A report is a `.malloy` file in the package, outside `public/`, whose
 * model-level `## artifact` tag parses, does not set `kind=`, and lists its
 * tiles when it is linear, and which is not the package's root `index.malloy`.
 * A legacy `.malloynb` is also a report (linear, read-only). Where a file lives
 * carries no meaning: `dashboards/` and `notebooks/` are ordinary directories.
 */

import { routeGroup } from "../core/annotations/annotation_reader";
import {
   INDEX_MODEL_NAME,
   MODEL_FILE_SUFFIX,
   NOTEBOOK_FILE_SUFFIX,
} from "../../constants";
import { motlyTag, tagText } from "../core/annotations/motly";
import type { LogMessage, ModelDef } from "@malloydata/malloy";
import { ownModelNoteObjects } from "../core/annotations/annotations";
import {
   cellsUnreadableProblem,
   isArtifactNoteText,
   isNotebookReaderError,
   modelNotesOfText,
   parseNotebookText,
   readNotebookCells,
} from "./notebook";

/** How a report's tiles are placed: one column top to bottom, or a grid. */
export type ReportLayout = "grid" | "linear";

/** The package directory Publisher serves as raw static files; never a report's home. */
const PUBLIC_DIR = "public";

/**
 * True for a path inside the package's `public/` directory. The first segment
 * is compared without case: on a case-insensitive file system `Public/x.malloy`
 * IS `public/x.malloy`, and refusing it on a case-sensitive one costs nothing.
 * A symlink into `public/` is caught where the write path resolves the real
 * directory (`Environment.writeModelFileTransactional`).
 */
export function isUnderPublicDir(modelPath: string): boolean {
   const first = modelPath.replace(/^\.\//, "").split("/")[0];
   return first.toLowerCase() === PUBLIC_DIR;
}

/**
 * True for the package's root `index.malloy` in any letter case: on a
 * case-insensitive file system `Index.malloy` IS that file. Reserved for the
 * surface, so never a report, read or written. (Which file DECIDES the surface
 * is exact, `package_manifest.ts`: a root `Index.malloy` publishes nothing.)
 */
export function isRootIndexPath(modelPath: string): boolean {
   return modelPath.replace(/^\.\//, "").toLowerCase() === INDEX_MODEL_NAME;
}

/**
 * True for a package-relative path that CAN be a report: a `.malloy` or a
 * `.malloynb`, outside `public/`, and not the root `index.malloy`. Whether it
 * IS one depends on its tags.
 */
export function isReportEligiblePath(modelPath: string): boolean {
   if (
      !modelPath.endsWith(MODEL_FILE_SUFFIX) &&
      !modelPath.endsWith(NOTEBOOK_FILE_SUFFIX)
   )
      return false;
   if (isUnderPublicDir(modelPath)) return false;
   return !isRootIndexPath(modelPath);
}

/**
 * Why a report cannot be written at `modelPath` (already a safe relative
 * path), or undefined when it can: a `.malloy` outside `public/` other than
 * the root `index.malloy` in any case ({@link isRootIndexPath}). The one rule
 * for the write route and the write itself.
 */
export function reportWritePathProblem(modelPath: string): string | undefined {
   if (!modelPath.endsWith(MODEL_FILE_SUFFIX))
      return `Only a report, a \`.malloy\` file, can be written here, not \`${modelPath}\`.`;
   if (isUnderPublicDir(modelPath))
      return `\`${modelPath}\` is in \`public/\`, which is served as raw static files, so a report cannot be written there.`;
   if (isRootIndexPath(modelPath))
      return `\`${INDEX_MODEL_NAME}\` at the package root is the package's surface, never a report, so it cannot be written here.`;
   return undefined;
}

/** A report's display label: its basename without the extension. Never its identity. */
export function reportName(modelPath: string): string {
   const basename = modelPath.slice(modelPath.lastIndexOf("/") + 1);
   for (const suffix of [MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX]) {
      if (basename.endsWith(suffix)) return basename.slice(0, -suffix.length);
   }
   return basename;
}

/** A `layout=` value, or undefined for anything else. */
function parseLayoutValue(value: string | undefined): ReportLayout | undefined {
   return value === "grid" || value === "linear" ? value : undefined;
}

/**
 * What a file's model-level notes make it (`docs/reports-design.md` §1, §2).
 *
 * - `none`: no model-level `## artifact` note, so not a report.
 * - `unparsed`: an artifact note the tag parser rejects, so not a report; the
 *   lint says why.
 * - `kind-removed`: the tag sets `kind=`, which is no longer read, so not a
 *   report; the lint says to write `layout=`.
 * - `cells-removed`: the tag reads as linear and lists no `tiles`, the retired
 *   form of a linear report written as `run:` cells, so not a report; the lint
 *   says to list the tiles. `unknownLayout` is set when the tag names a layout
 *   Publisher does not know (`layout=Grid`), which is what made it read as
 *   linear, so the lint names that instead.
 * - `report`: a report, with its layout.
 */
export type ReportTag =
   | { status: "none" }
   | { status: "unparsed" }
   | { status: "kind-removed"; kind: string }
   | { status: "cells-removed"; unknownLayout?: string }
   | { status: "report"; layout: ReportLayout };

/**
 * The one reader of a report's tag, over a file's model-level notes: its own
 * compiled `##` notes, or the same notes read off its text
 * ({@link readReportTagOfText}).
 *
 * The layout, first match wins: `layout=grid|linear`; else grid when the tag
 * lists `tiles` (an empty list counts) or a model-level `dashboard { … }` grid
 * tag is present; else linear. A linear tag with no `tiles` key is the retired
 * cell format, so no report. A `tiles` that is not a list (`tiles=foo`) is
 * unparsed.
 */
export function readReportTag(modelNotes: readonly string[]): ReportTag {
   const tags = motlyTag(modelNotes);
   const artifact = routeGroup(tags, "artifact");
   if (!artifact)
      return modelNotes.some(isArtifactNoteText)
         ? { status: "unparsed" }
         : { status: "none" };
   const kind = tagText(artifact, "kind");
   if (kind !== undefined) return { status: "kind-removed", kind };
   const hasTiles = artifact.has("tiles");
   if (hasTiles && artifact.array("tiles") === undefined)
      return { status: "unparsed" };
   const declared = tagText(artifact, "layout");
   const layout =
      parseLayoutValue(declared) ??
      (hasTiles || routeGroup(tags, "dashboard") !== undefined
         ? "grid"
         : "linear");
   if (layout === "linear" && !hasTiles)
      return declared !== undefined && parseLayoutValue(declared) === undefined
         ? { status: "cells-removed", unknownLayout: declared }
         : { status: "cells-removed" };
   return { status: "report", layout };
}

/** {@link readReportTag} over text that is not compiled: a file that failed to, or text handed to the write path or the compile check. */
export function readReportTagOfText(text: string): ReportTag {
   return readReportTag(modelNotesOfText(text));
}

/**
 * Whether text carries a model-level artifact tag at all, parsed or not: what
 * the write path asks of a body before compiling it, so a tag the author got
 * wrong reaches the compile and its findings rather than "not a report".
 */
export function carriesArtifactTag(text: string): boolean {
   return (
      mayCarryArtifactTag(text) && readReportTagOfText(text).status !== "none"
   );
}

/**
 * False only for text that cannot carry an artifact tag because the word is
 * nowhere in it: a substring test, so the callers that would otherwise parse
 * every model in a package (the compile lint, the write path) skip the parse
 * for the untagged majority. True says nothing; the parse decides.
 */
export function mayCarryArtifactTag(text: string): boolean {
   return text.includes("artifact");
}

/**
 * The compile problem for a linear report the reader would refuse, so a
 * compile check (an agent's, or the builder's save gate) fails on a report
 * that would not open. Undefined for anything that is not a linear report
 * (this module), wherever the file lives.
 */
export function notebookReaderProblem(
   modelPath: string,
   text: string,
   modelDef: ModelDef,
   url: string,
): LogMessage | undefined {
   if (!isReportEligiblePath(modelPath)) return undefined;
   const tag = readReportTag(
      ownModelNoteObjects(modelDef).map((note) => note.text),
   );
   if (tag.status !== "report" || tag.layout !== "linear") return undefined;
   const parse = parseNotebookText(text);
   const error = isNotebookReaderError(parse)
      ? parse
      : readNotebookCells(parse, modelDef, text).error;
   return error && cellsUnreadableProblem(error, url);
}
