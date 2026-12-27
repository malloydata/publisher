// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The bounds on a tag's copies (`b := $a`) and references (`b=$a`).
 *
 * MALLOY-GAP: copies and references are bounded here, before the tag parser
 * reads them, and a tag past a bound is refused with a {@link TagCopiesError}.
 * When the parser bounds them itself, delete this file and the imports of it.
 *
 * The count is made where a parse session finishes, which every parse by
 * `@malloydata/malloy-tag` does, Malloy's own included, over all the lines
 * the session was given. That class is module state of one thread. Importing
 * this file is what applies the bound there, so every file that parses a tag
 * or makes a Malloy `Runtime` imports it (pinned by tag_copies.spec.ts).
 *
 * Malloy's renderer carries a parser of its own, which this does not reach:
 * {@link assertResultTagCopies} counts a result's tags before the renderer
 * reads them.
 */

import {
   Annotations,
   routeOf,
   tagFromAnnotations,
   type ModelDef,
} from "@malloydata/malloy";
import { TagParser } from "@malloydata/malloy-tag";
import type {
   ArrayElement,
   Statement,
} from "@malloydata/motly-ts-parser/build/parser/src/ast";
import {
   chunk,
   executeChunked,
   flatten,
   topoSort,
   type Transformer,
} from "@malloydata/motly-ts-parser/build/parser/src/interpreter";
import type {
   MOTLYDataNode,
   MOTLYNode,
} from "@malloydata/motly-ts-parser/build/interface/src/types";
import { BadRequestError, ModelCompilationError } from "../../../errors";
import { assertTestSeam } from "../../../test_seam";

/** The most properties and values the copies in one tag may add up to. */
export const MAX_COPIED_NODES = 2_000;
/** The most copies one tag may make, whatever their size. */
export const MAX_TAG_COPIES = 500;
/** {@link MAX_COPIED_NODES}, for all the tags of one result together. */
export const MAX_COPIED_NODES_PER_RESULT = 10_000;
/** The most reading steps one tag may take; see {@link readingSteps}. */
const MAX_READING_STEPS = 10_000_000;
/** {@link MAX_READING_STEPS}, for all the tags of one result together. */
const MAX_READING_STEPS_PER_RESULT = 30_000_000;

/** A tag, or a result's tags, whose copies pass a bound of this module. */
export class TagCopiesError extends BadRequestError {
   constructor(subject = "an annotation") {
      super(
         `The annotations were not read: the copies (\`:=\`) and references (\`$\`) in ${subject} add up to more than a tag may hold. Fix: write fewer of them, or copy smaller tags.`,
      );
      this.name = "TagCopiesError";
   }
}

/** One parsed line, as the parse session holds it. */
interface ParsedLine {
   stmts: Statement[];
   parseId: number;
}

interface ParseSession {
   accumulated: ParsedLine[];
   finish(): unknown;
}

const OPTIONS = {};

/** What a statement costs beside a comparison with one reference. */
const STATEMENT_STEPS = 4;

/** The length of a path, a long name counted as more than one segment. */
function lengthOf(path: readonly string[]): number {
   let length = 0;
   for (const name of path) length += 1 + name.length / 16;
   return length;
}

/**
 * An estimate of the steps it takes to read `lines`, from the statements and
 * references of each tag in them. An array element's properties are a tag of
 * their own. Linear in the text.
 */
function readingSteps(lines: readonly ParsedLine[]): number {
   let total = 0;
   const readTag = (blocks: readonly Statement[][], depth: number): void => {
      const tag = { statements: 0, paths: 0, references: 0, targets: 0 };
      const readElements = (
         elements: readonly ArrayElement[],
         inside: number,
      ): void => {
         for (const { value, properties } of elements) {
            if (value?.kind === "array") {
               readElements(value.elements, inside + 1);
            }
            if (properties !== null) readTag([properties], inside);
         }
      };
      const read = (statements: readonly Statement[], above: number): void => {
         for (const statement of statements) {
            const length =
               above + ("path" in statement ? lengthOf(statement.path) : 0);
            tag.statements++;
            tag.paths += length;
            if ("value" in statement) {
               const { value } = statement;
               if (value.kind === "array") {
                  readElements(value.elements, depth + 1);
               } else if (value.value.kind === "reference") {
                  tag.references++;
                  tag.targets += lengthOf(
                     value.value.path.map((part) =>
                        part.kind === "name" ? part.name : "",
                     ),
                  );
               }
            }
            if ("properties" in statement && statement.properties) {
               read(statement.properties, length);
            }
         }
      };
      for (const block of blocks) read(block, 0);
      total +=
         depth ** 2 *
         (tag.paths * (STATEMENT_STEPS + tag.references) +
            tag.statements * tag.targets);
   };
   readTag(
      lines.map(({ stmts }) => stmts),
      1,
   );
   return total;
}

type Count = { copies: number; nodes: number };

/**
 * How many nodes the copies in `lines` add up to. Counted by applying the
 * parser's own steps in its own order, one at a time, so no more than one
 * copy past the bound is ever made. Throws {@link TagCopiesError} there.
 */
function copiedNodes(lines: readonly ParsedLine[]): number {
   const count = { copies: 0, nodes: 0 };
   for (const { stmts } of lines) countInArrays(stmts, count);
   countSteps(
      lines.flatMap(({ stmts, parseId }) =>
         flatten(stmts, { parseId, options: OPTIONS }),
      ),
      count,
   );
   return count.nodes;
}

/**
 * An array element's properties are a tag of their own, read innermost first
 * and onto the element's value. An element that is a reference has none.
 */
function countInArrays(stmts: readonly Statement[], count: Count): void {
   const elementsOf = (elements: readonly ArrayElement[]): void => {
      for (const { value, properties } of elements) {
         if (value?.kind === "array") elementsOf(value.elements);
         if (properties === null || isReference(value)) continue;
         countInArrays(properties, count);
         countSteps(
            flatten(properties, { parseId: 0, options: OPTIONS }),
            count,
            value,
         );
      }
   };
   for (const stmt of stmts) {
      if ("value" in stmt && stmt.value.kind === "array") {
         elementsOf(stmt.value.elements);
      }
      if ("properties" in stmt && stmt.properties) {
         countInArrays(stmt.properties, count);
      }
   }
}

function isReference(value: ArrayElement["value"]): boolean {
   return value?.kind === "scalar" && value.value.kind === "reference";
}

/** `value` is what the node the steps apply to already holds. */
function countSteps(
   steps: Transformer[],
   count: Count,
   value: ArrayElement["value"] = null,
): void {
   const copies = steps.filter((step) => step.op.kind === "clone").length;
   if (copies === 0) return;
   count.copies += copies;
   if (count.copies > MAX_TAG_COPIES) throw new TagCopiesError();
   const { splits, deps } = chunk(steps);
   const root: MOTLYDataNode = {};
   if (value !== null) {
      const set = { path: [], op: { kind: "setValue", value } };
      executeChunked(
         [set as unknown as Transformer],
         [0, 1],
         [0],
         root,
         OPTIONS,
      );
   }
   for (const index of topoSort(deps).order) {
      for (const step of steps.slice(splits[index], splits[index + 1])) {
         const before = nodeAt(root, step.path);
         executeChunked([step], [0, 1], [0], root, OPTIONS);
         if (step.op.kind !== "clone") continue;
         const copy = nodeAt(root, step.path);
         // A copy that was not made leaves the node as it was.
         if (copy !== before) count.nodes += sizeOf(copy);
         if (count.nodes > MAX_COPIED_NODES) throw new TagCopiesError();
      }
   }
}

function nodeAt(root: MOTLYDataNode, path: string[]): MOTLYNode | undefined {
   let node: MOTLYNode | undefined = root;
   for (const name of path) {
      if (node === undefined || "linkTo" in node) return undefined;
      const properties: Record<string, MOTLYNode> | undefined = node.properties;
      node =
         properties && Object.hasOwn(properties, name)
            ? properties[name]
            : undefined;
   }
   return node;
}

/** The nodes in `node`, itself included. */
function sizeOf(node: MOTLYNode | undefined): number {
   if (node === undefined) return 0;
   let size = 0;
   const left: MOTLYNode[] = [node];
   for (let next = left.pop(); next !== undefined; next = left.pop()) {
      size++;
      if ("linkTo" in next) continue;
      if (Array.isArray(next.eq)) for (const e of next.eq) left.push(e);
      for (const child of Object.values(next.properties ?? {}))
         left.push(child);
   }
   return size;
}

/** The parse session a `TagParser` holds, which it does not export. */
function sessionOf(parser: TagParser): ParseSession {
   return (parser as unknown as { session: ParseSession }).session;
}

/** What the copies of the tag this thread parsed last add up to. */
let lastCopied = 0;
/** The {@link readingSteps} of the tag this thread parsed last. */
let lastSteps = 0;
/** {@link lastCopied}, for the spec. */
export function lastCopiedForTests(): number {
   assertTestSeam("lastCopiedForTests");
   return lastCopied;
}

const sessionClass = Object.getPrototypeOf(
   sessionOf(new TagParser()),
) as ParseSession;
const finish = sessionClass.finish;
sessionClass.finish = function (this: ParseSession) {
   lastCopied = 0;
   lastSteps = readingSteps(this.accumulated);
   if (lastSteps > MAX_READING_STEPS) throw new TagCopiesError();
   lastCopied = copiedNodes(this.accumulated);
   return finish.call(this);
};

type StableAnnotation = Parameters<typeof routeOf>[0];

/** The routes of the `notes` that refer to a tag: no other needs a count. */
function referringRoutes(notes: readonly StableAnnotation[]): Set<string> {
   const routes = new Set<string>();
   for (const note of notes) {
      const route = note.value.includes("$") ? routeOf(note) : undefined;
      if (route !== undefined) routes.add(route);
   }
   return routes;
}

/**
 * Refuse to load a compiled model (its compilation error) that has a tag past
 * the bound anywhere, read with what it inherits as Malloy reads it. Without
 * this, a tag nothing reads at load would fail the queries that read it.
 */
export function assertModelTagCopies(
   modelDef: ModelDef,
   modelAnnotations: Annotations,
): void {
   // The `##` lines of the file and of what it imports.
   assertTagCopies(modelAnnotations);
   const seen = new Set<object>();
   const left: unknown[] = [modelDef];
   while (left.length > 0) {
      const next = left.pop();
      if (typeof next !== "object" || next === null || seen.has(next)) continue;
      seen.add(next);
      for (const [key, value] of Object.entries(next)) {
         if (key !== "annotations") left.push(value);
         else if (value) assertTagCopies(new Annotations(value));
      }
   }
}

function assertTagCopies(annotations: Annotations): void {
   const notes = annotations.texts().map((value) => ({ value }));
   try {
      for (const route of referringRoutes(notes)) annotations.parseAsTag(route);
   } catch (error) {
      if (!(error instanceof TagCopiesError)) throw error;
      throw new ModelCompilationError(error);
   }
}

function isAnnotation(value: unknown): value is StableAnnotation {
   const text = (value as { value?: unknown } | null)?.value;
   return typeof text === "string" && text.startsWith("#");
}

/**
 * Refuse a result (a 400) whose tags' copies pass the bound of one tag, or
 * {@link MAX_COPIED_NODES_PER_RESULT} together. Called before a result goes
 * to Malloy's renderer, which reads each of its annotation lists by route,
 * with the same function as here.
 */
export function assertResultTagCopies(result: object): void {
   let copied = 0;
   let steps = 0;
   const left: unknown[] = Object.entries(result)
      .filter(([key]) => key !== "data")
      .map(([, value]) => value);
   while (left.length > 0) {
      const next = left.pop();
      if (typeof next !== "object" || next === null) continue;
      const notes: StableAnnotation[] = [];
      for (const value of Object.values(next)) {
         if (Array.isArray(next) && isAnnotation(value)) notes.push(value);
         else left.push(value);
      }
      for (const route of referringRoutes(notes)) {
         tagFromAnnotations(notes, route);
         copied += lastCopied;
         steps += lastSteps;
         if (
            copied > MAX_COPIED_NODES_PER_RESULT ||
            steps > MAX_READING_STEPS_PER_RESULT
         ) {
            throw new TagCopiesError("the result's annotations");
         }
      }
   }
}
