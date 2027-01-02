// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether a field that a stored table answers still means what it meant when the table
 * was built, in the source that a query reads it from.
 *
 * Malloy binds the names that a definition reads late, in the source that it is read
 * from. So where an extension leaves out a field and declares its name again, a field
 * over that name has another value there, and the stored column has the old one:
 *
 *    source: s is t extend { dimension: a is k, b is a + 1 }
 *    source: x is s extend { except: a } extend { dimension: a is 100 }   // `b` is 101
 *
 * A name that is only left out has no other meaning: the column still answers for what
 * reads it. The extension can be the author's or the text of a query.
 */

import type { ModelDef } from "@malloydata/malloy";
import { canonicalJson } from "../../address/digest";
import { activeName, fieldsByName, isRealJoin } from "../../model/ir/fields";
import { resolveStructRef } from "../../model/ir/prepared_query";
import { listOf, nodesIn, type Obj } from "./access_terms";

/** A stored source, with which of its fields its table answers. */
export interface AnsweredSource {
   readonly def: Obj;
   answers(name: string): boolean;
}

type Fields = ReadonlyMap<string, Obj>;

export class RedeclaredFields {
   private readonly fields = new Map<Obj, Fields>();
   /** Of each source, the names that mean something else than in the stored one. */
   private readonly changed = new Map<Obj, Map<Obj, ReadonlySet<string>>>();
   /**
    * The names that a stage of the query adds to its source. Malloy reads the source's
    * own `where:` with them too, and a source that lacks such a name can be that one.
    */
   private readonly added = new Set<string>();

   constructor(private readonly stored: readonly AnsweredSource[]) {}

   /** Whether any source that `query` can read has such a field. */
   inQuery(query: Obj, modelDef: ModelDef): boolean {
      const sources = new Set<Obj>();
      this.addQuery(query, modelDef, sources);
      return [...sources].some((struct) =>
         this.stored.some((one) => {
            const changed = this.changedIn(one.def, struct);
            return (
               changed.size > 0 &&
               [...this.fieldsOf(one.def).keys()].some(
                  (name) =>
                     this.isOf(one, name, struct) &&
                     this.isReadOver(one, name, changed),
               )
            );
         }),
      );
   }

   /**
    * Whether a table answers `name`, read from `struct`, and it reads a name that is
    * declared again there. Asked after {@link inQuery}.
    */
   has(name: string, struct: Obj): boolean {
      const holders = this.stored.filter((one) => this.isOf(one, name, struct));
      // One that is not: a table of a nearer source, which declares the name again itself.
      return (
         holders.length > 0 &&
         holders.every((one) =>
            this.isReadOver(one, name, this.changedIn(one.def, struct)),
         )
      );
   }

   /** Whether `name` in `struct` is the field of `one` that its table answers. */
   private isOf(one: AnsweredSource, name: string, struct: Obj): boolean {
      return (
         one.answers(name) &&
         isSameField(
            this.fieldsOf(one.def).get(name),
            this.fieldsOf(struct).get(name),
         )
      );
   }

   /** Whether the field `name` of `one` reads one of `changed`, at any depth. */
   private isReadOver(
      one: AnsweredSource,
      name: string,
      changed: ReadonlySet<string>,
   ): boolean {
      if (changed.size === 0) return false;
      const fields = this.fieldsOf(one.def);
      const seen = new Set([name]);
      for (const at of seen) {
         for (const read of namesRead(fields.get(at))) {
            if (changed.has(read)) return true;
            seen.add(read);
         }
      }
      return false;
   }

   private changedIn(source: Obj, struct: Obj): ReadonlySet<string> {
      const bySource = this.changed.get(struct) ?? new Map();
      this.changed.set(struct, bySource);
      let found: ReadonlySet<string> | undefined = bySource.get(source);
      if (!found) {
         const there = this.fieldsOf(struct);
         found = new Set(
            [...this.fieldsOf(source)].flatMap(([name, def]) => {
               const now = there.get(name);
               const isChanged = now
                  ? !isSameMeaning(def, now)
                  : this.added.has(name);
               return isChanged ? [name] : [];
            }),
         );
         bySource.set(source, found);
      }
      return found;
   }

   private fieldsOf(struct: Obj): Fields {
      let found = this.fields.get(struct);
      if (!found) {
         found = fieldsByName<Obj>(struct);
         this.fields.set(struct, found);
      }
      return found;
   }

   /** Adds to `sources` each source that `query` can read, and takes what its stages add to one. */
   private addQuery(query: Obj, modelDef: ModelDef, sources: Set<Obj>): void {
      const pipeline = (stages: unknown): void => {
         for (const { extendSource, queryFields } of listOf(stages)) {
            for (const def of listOf(extendSource)) {
               this.added.add(activeName(def));
               if (isRealJoin(def)) source(def);
            }
            for (const field of listOf(queryFields)) pipeline(field.pipeline);
         }
      };
      const source = (struct: Obj | undefined): void => {
         if (!struct || sources.has(struct)) return;
         sources.add(struct);
         for (const def of this.fieldsOf(struct).values()) {
            if (isRealJoin(def)) source(def);
            else if (def.type === "turtle") pipeline(def.pipeline);
         }
         if (struct.type === "query_source") read(struct.query as Obj);
         if (struct.type === "composite")
            listOf(struct.sources).forEach(source);
         for (const part of listOf(struct.selectSegments)) {
            if (part.type === "query") read(part);
            else source(part);
         }
      };
      const read = (one: Obj): void => {
         for (const ref of [one.structRef, one.compositeResolvedSourceDef]) {
            if (ref) source(resolveStructRef(ref, modelDef) as Obj | undefined);
         }
         pipeline(one.pipeline);
      };
      read(query);
   }
}

/** The names that the definition of a field, or the `on:` of a join, reads in its source, joins too. */
function namesRead(def: Obj | undefined): string[] {
   const read = (e: unknown): string[] =>
      nodesIn(e).flatMap((node) => {
         if (node.node === "filterCondition") return read(node.e);
         // An aggregate over a join has the path to it.
         const path = node.node === "field" ? node.path : node.structPath;
         return ((path as string[] | undefined) ?? []).slice(0, 1);
      });
   return read([def?.e, def?.onExpression]);
}

/** Whether `a` and `b` are one declaration: its text, what it renames, and its place. */
export const isSameField = (a: Obj | undefined, b: Obj | undefined): boolean =>
   a !== undefined &&
   b !== undefined &&
   (a === b || definitionOf(a) === definitionOf(b));

/**
 * Whether `a` and `b` say the same of one name, written in one place or in two: what a
 * scalar's text reads is compared by itself. A join is compared by its place too, as its
 * text does not say what it joins.
 */
const isSameMeaning = (a: Obj, b: Obj): boolean =>
   isSameField(a, b) ||
   (a.e !== undefined &&
      !isRealJoin(a) &&
      !isRealJoin(b) &&
      textOf(a) === textOf(b));

/** What a scalar says, less where each part of it is written. */
const textOf = ({ name, e }: Obj): string =>
   canonicalJson(
      JSON.parse(
         JSON.stringify([name, e], (key, value) =>
            key === "at" ? undefined : value,
         ),
      ),
   );

const definitionOf = ({ name, e, onExpression, location }: Obj): string =>
   canonicalJson({ name, e, onExpression, location });
