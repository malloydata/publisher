// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useServer } from "@malloy-publisher/sdk";

/**
 * Whether the server accepts `includeHiddenFilesAndSources=true` (its
 * `rest.includeHiddenFilesAndSources` setting, reported on `/status`):
 * undefined until the server answers. A server that cannot say (an older one,
 * a failed request) counts as refusing it, so the Console never asks for what
 * it would be refused.
 *
 * Read from the server provider's own `/status` query: a second query on the
 * same key would refetch `/status` when it mounts.
 */
export function useHiddenFilesAccepted(): boolean | undefined {
   return useServer().hiddenFilesAccepted;
}
