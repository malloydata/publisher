// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { CompiledModel } from "../../client";
import { useQueryWithApiError } from "../../hooks/useQueryWithApiError";
import { parseResourceUri } from "../../utils/formatting";
import { useServer } from "../ServerProvider";

/**
 * Custom hook for fetching model data. Combines usePackage context with
 * useQueryWithApiError to fetch a compiled model.
 *
 * `includeHiddenFilesAndSources` reads a file the package's `index.malloy`
 * hides; the host sends it only for a reader who can edit the package.
 */
export function useModelData(
   resourceUri: string,
   enabled: boolean = true,
   includeHiddenFilesAndSources: boolean = false,
) {
   const { modelPath, environmentName, packageName, versionId } =
      parseResourceUri(resourceUri);
   const { apiClients } = useServer();

   return useQueryWithApiError<CompiledModel>({
      queryKey: [
         "package",
         environmentName,
         packageName,
         modelPath,
         versionId,
         // A separate entry, so the hidden read never answers a plain one.
         ...(includeHiddenFilesAndSources ? ["off-surface"] : []),
      ],
      queryFn: async () => {
         const response = await apiClients.models.getModel(
            environmentName,
            packageName,
            modelPath,
            versionId,
            includeHiddenFilesAndSources ? true : undefined,
            undefined,
            // Every part but the server's full `modelDef`, which nothing here
            // reads and which is most of a large model's read.
            ["content", "modelInfo", "sourceInfos"],
         );
         return response.data;
      },
      enabled: enabled,
   });
}
