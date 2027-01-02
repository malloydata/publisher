// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../../api";
import {
   copiedFromHidden,
   hiddenJoinOn,
   withoutHiddenTargets,
   type FieldShape,
   type JoinTree,
} from "../model/hidden_joins";
import { splitSourcePath } from "./explore_walk";
import { getDescriptionFromTags } from "./field_helpers";

type ApiModelEntities = components["schemas"]["ModelEntities"];
type ApiEntityField = components["schemas"]["EntityField"];
type ApiSourceEntities = components["schemas"]["SourceEntities"];
type ApiSourceSchemaField = components["schemas"]["SourceSchemaField"];

/**
 * A model's `GET …/entities` entry, with each join to a hidden source cut to
 * what the join itself wrote and the names and types of its fields
 * (`model/hidden_joins.ts`).
 */
export function entitiesWithoutHiddenTargets(
   model: ApiModelEntities,
   joinsOf: (sourceName: string) => JoinTree,
   hidden: (id: string) => boolean,
): ApiModelEntities {
   /** The tree and the path in it of a field or join of `source`, itself maybe `root.join`. */
   const at = (source: string, path?: string) => {
      const { rootSourceName, joinPath } = splitSourcePath(source);
      const whole = [joinPath, path].filter(Boolean).join(".");
      return [joinsOf(rootSourceName), whole, hidden] as const;
   };
   const shownField = (field: ApiEntityField): ApiEntityField => {
      const join = hiddenJoinOn(...at(field.source, field.name));
      if (join) return fieldOutline(field, join.last ? join.join.notes : []);
      const copied = copiedFromHidden(...at(field.source, field.name));
      if (copied) {
         const { doc: _doc, docInheritedFrom: from, ...rest } = field;
         const kept = copied.keep(field.annotations);
         const annotations = field.annotations.filter((_, i) => kept[i]);
         const own = getDescriptionFromTags(annotations);
         // One it took from the field it is defined as.
         const lent =
            own === undefined && from !== undefined
               ? getDescriptionFromTags(copied.lent.map((line) => line.trim()))
               : undefined;
         return {
            ...rest,
            annotations,
            ...(own !== undefined && { doc: own }),
            ...(lent !== undefined && { doc: lent, docInheritedFrom: from }),
         };
      }
      return field;
   };
   const shownSource = (source: ApiSourceEntities): ApiSourceEntities => {
      if (!hiddenJoinOn(...at(source.name))) return source;
      const { modelPath, name, joinOnly, queryable } = source;
      return { modelPath, name, joinOnly, queryable };
   };
   return {
      ...model,
      ...(model.fields && { fields: model.fields.map(shownField) }),
      ...(model.sources && { sources: model.sources.map(shownSource) }),
      ...(model.sourceSchemas && {
         sourceSchemas: model.sourceSchemas.map((schema) => ({
            ...schema,
            fields: withoutHiddenTargets(
               schema.fields,
               joinsOf(schema.name),
               hidden,
               SCHEMA_FIELDS,
            ),
         })),
      }),
   };
}

function fieldOutline(
   field: ApiEntityField,
   notes: readonly string[],
): ApiEntityField {
   const { name, source, kind, dataType, join } = field;
   const annotations = notes.map((note) => note.trim());
   const doc = getDescriptionFromTags(annotations);
   return {
      name,
      source,
      kind,
      ...(dataType !== undefined && { dataType }),
      // The declaration of a join names what it points at.
      code: "",
      annotations,
      ...(doc !== undefined && { doc }),
      table: {},
      ...(join && {
         join: {
            nested: join.nested,
            ...(join.relationship && { relationship: join.relationship }),
         },
      }),
   };
}

const SCHEMA_FIELDS: FieldShape<ApiSourceSchemaField> = {
   fieldsOf: (field) => field.fields,
   withFields: (field, fields) => ({ ...field, fields }),
   outline: ({ kind, name, type, fields }, notes) => ({
      kind,
      name,
      ...(type !== undefined && { type }),
      ...(notes.length > 0 && {
         annotations: notes.map((note) => note.trim()),
      }),
      ...(fields && {
         fields: fields.map((f) => SCHEMA_FIELDS.outline(f, [])),
      }),
   }),
   withoutLines: (field, cutAt, path) => {
      const kept = field.annotations && cutAt(path)?.keep(field.annotations);
      return kept
         ? {
              ...field,
              annotations: field.annotations?.filter((_, i) => kept[i]),
           }
         : field;
   },
};
