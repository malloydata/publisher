// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useServer } from "@malloy-publisher/sdk";
import { useQuery } from "@tanstack/react-query";

/**
 * Whether `environmentName` is the environment the server watches, which
 * mounts its packages from their source folders: undefined until the server
 * answers. It reads `watchedEnvironment` on `GET /status`; a server that
 * cannot say (an older one, a failed request) counts as watching nothing.
 *
 * It asks only while `enabled` (the Code view or the package page is open),
 * and asks again each time it is enabled: an answer kept from earlier is not
 * used while the new one is on its way, so a watch started or stopped since is
 * never missed.
 */
export function useWatchedEnvironment(
   environmentName: string | undefined,
   enabled: boolean,
): boolean | undefined {
   const { apiClients, server } = useServer();
   const { data, isPending, isFetching } = useQuery({
      queryKey: ["watchStatus", server],
      queryFn: async () => {
         try {
            const response = await apiClients.publisher.getStatus();
            return {
               watchedEnvironment: (
                  response.data as { watchedEnvironment?: string }
               ).watchedEnvironment,
            };
         } catch {
            return { watchedEnvironment: undefined };
         }
      },
      enabled,
      staleTime: 0,
      refetchOnMount: "always",
   });
   if (!enabled || isPending || isFetching) return undefined;
   return (
      environmentName !== undefined &&
      data?.watchedEnvironment === environmentName
   );
}
