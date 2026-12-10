// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useServer } from "@malloy-publisher/sdk";
import { useQuery } from "@tanstack/react-query";

/**
 * Whether `environmentName` is the environment the server watches, which
 * mounts its packages from their source folders: undefined until the server
 * answers. A server that cannot say (an older one, a failed request) counts as
 * watching nothing.
 */
export function useWatchedEnvironment(
   environmentName: string | undefined,
): boolean | undefined {
   const { apiClients, server } = useServer();
   const { data, isPending } = useQuery({
      queryKey: ["watchStatus", server],
      queryFn: async () => {
         try {
            const response = await apiClients.watchMode.getWatchStatus();
            return response.data;
         } catch {
            return { enabled: false, environmentName: undefined };
         }
      },
      staleTime: 60_000,
   });
   if (isPending) return undefined;
   return (
      data?.enabled === true &&
      environmentName !== undefined &&
      data.environmentName === environmentName
   );
}
