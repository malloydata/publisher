// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useServer } from "@malloy-publisher/sdk";
import { useQuery } from "@tanstack/react-query";

/**
 * Whether the server accepts `includeHiddenFilesAndSources=true` (its
 * `rest.includeHiddenFilesAndSources` setting, reported on `/status`):
 * undefined until the server answers. A server that cannot say (an older one,
 * a failed request) counts as refusing it, so the Console never asks for what
 * it would be refused.
 *
 * It shares `/status` with the server provider, under the same key.
 */
export function useHiddenFilesAccepted(): boolean | undefined {
   const { apiClients, server } = useServer();
   const { data, isPending, isError } = useQuery({
      queryKey: ["status", server],
      retry: 3,
      queryFn: async () => (await apiClients.publisher.getStatus()).data,
   });
   if (isError) return false;
   if (isPending) return undefined;
   return (
      (data as { includeHiddenFilesAndSources?: boolean } | undefined)
         ?.includeHiddenFilesAndSources === true
   );
}
