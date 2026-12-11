// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import type { EntityField, ModelEntities } from "../../client";
import { useServer } from "../ServerProvider";
import type { FieldEntity } from "./fieldEntities";
import { httpStatusOf } from "./httpStatus";

/**
 * One model's fields as the server's `GET …/packages/{pkg}/entities` lists
 * them, in the viewer's {@link FieldEntity} shape. Undefined when the listing
 * has no entry for the model, or the entry is a failed compile: the page then
 * reads its code from the file's text alone.
 *
 * The server writes each field's declaration from the file that declares it,
 * so a view a model imports has its code here even though the model's own
 * text does not hold it.
 */
export function modelFieldEntities(
   models: ReadonlyArray<ModelEntities>,
   modelPath: string,
): FieldEntity[] | undefined {
   const model = models.find((m) => m.modelPath === modelPath);
   if (!model || model.error) return undefined;
   return (model.fields ?? []).map(toFieldEntity);
}

function toFieldEntity(field: EntityField): FieldEntity {
   const { table, join } = field;
   return {
      name: field.name,
      source: field.source,
      fieldType: field.kind,
      code: field.code || undefined,
      table:
         table?.connection && table.name
            ? {
                 connectionName: table.connection,
                 catalogName: table.catalog,
                 schemaName: table.schema,
                 tableName: table.name,
              }
            : undefined,
      // A join to a source declared in a file of its own; one that exists only
      // inside the join (`nested`) has no page to open.
      joinTarget:
         join && !join.nested && join.sourceName && join.sourcePath
            ? { modelPath: join.sourcePath, sourceName: join.sourceName }
            : undefined,
   };
}

/**
 * The server's entities for one model, for a page whose host passes none.
 * Read with the page's own `includeHiddenFilesAndSources`, so the server
 * applies the model read's rules to it: files off the package's surface and
 * sources locked with `#(authorize) false` are left out unless the page may
 * see them. One read per package, shared by every model page of it.
 *
 * A server without the route (404) has no entities to give, which is not a
 * failure: the page reads code from the file's text, as it did before.
 */
export function useServerEntities({
   environmentName,
   packageName,
   modelPath,
   versionId,
   includeHiddenFilesAndSources,
   enabled,
}: {
   environmentName: string;
   packageName: string;
   modelPath: string;
   versionId?: string;
   includeHiddenFilesAndSources: boolean;
   enabled: boolean;
}): { entities?: FieldEntity[]; loading: boolean; error: boolean } {
   const { server, apiClients } = useServer();
   const query = useQuery({
      queryKey: [
         "model-viewer-entities",
         environmentName,
         packageName,
         versionId ?? "",
         ...(includeHiddenFilesAndSources ? ["off-surface"] : []),
         server,
      ],
      queryFn: async ({ signal }: { signal?: AbortSignal }) => {
         try {
            const response = await apiClients.packages.getPackageEntities(
               environmentName,
               packageName,
               versionId,
               includeHiddenFilesAndSources || undefined,
               { signal },
            );
            return response.data;
         } catch (error) {
            if (httpStatusOf(error) === 404) return [];
            throw error;
         }
      },
      ...(versionId && versionId !== "latest" ? { staleTime: Infinity } : {}),
      enabled: enabled && Boolean(environmentName && packageName && modelPath),
   });
   const entities = useMemo(
      () =>
         query.data ? modelFieldEntities(query.data, modelPath) : undefined,
      [query.data, modelPath],
   );
   return {
      entities,
      loading: enabled && query.isLoading,
      error: query.isLoadingError,
   };
}
