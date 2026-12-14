// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   encodeResourceUri,
   Loading,
   Model,
   useGivenUrlParams,
   useRouterClickHandler,
} from "@malloy-publisher/sdk";
import Box from "@mui/material/Box";
import { useLocation } from "react-router-dom";
import { packagePath } from "../../common/packageRoute";
import { PAGE_FRAME_SX } from "../pageFrame";
import {
   PrivateModelNote,
   publishedSourceHref,
   PUBLISHED_FILE,
   usePrivateFile,
} from "./PrivateModel";

/**
 * A `.malloy` file's Model view.
 *
 * `read` is the Code view's rule (`codeViewRead`): whether this reader may read
 * the files the package's `index.malloy` hides. Under it, a private file is
 * read and run with the hidden-files flag, so its author browses its sources
 * and runs its views like any other file's, under a line naming the published
 * sources everyone else queries. Without it the flag is never sent, and the
 * server answers a hidden file with its 404, as before. A published file is
 * read and run without the flag either way.
 */
export default function ModelFileView({
   environmentName,
   packageName,
   modelPath,
   versionId,
   versionSegment,
   read,
}: {
   environmentName: string;
   packageName: string;
   modelPath: string;
   versionId: string | undefined;
   versionSegment: string | undefined;
   read: { ready: boolean; includeHiddenFilesAndSources: boolean };
}) {
   const { search } = useLocation();
   const routerClick = useRouterClickHandler();
   // Given values ride in the query string, beside `?source=`, so a link to a
   // model (and its Copy link) opens with the values the page was running with.
   // The source is written by the same hook, so neither write drops the other
   // or the fragment.
   const { params: query, onGivensChange, setParam } = useGivenUrlParams();
   const privateFile = usePrivateFile({
      environmentName,
      packageName,
      modelPath,
      versionId,
      enabled: read.includeHiddenFilesAndSources,
   });
   if (!read.ready || privateFile.state === "loading")
      return <Loading text="Fetching Model..." />;
   const published = `${packagePath(
      environmentName,
      packageName,
      versionSegment,
   )}/${PUBLISHED_FILE}`;
   return (
      <Box sx={PAGE_FRAME_SX}>
         {privateFile.state === "private" && (
            <PrivateModelNote
               sources={privateFile.sources}
               sourceHref={(source) =>
                  publishedSourceHref(published, search, source)
               }
               onNavigate={(href, event) => routerClick(href, event)}
            />
         )}
         <Model
            resourceUri={encodeResourceUri({
               environmentName,
               packageName,
               modelPath,
               versionId,
            })}
            // Only for a private file, which `usePrivateFile` answers only under
            // the Code view's rule: a published file is read and run as before.
            includeHiddenFilesAndSources={privateFile.state === "private"}
            // The Explorer page's named queries wait for their Run; the model
            // viewer's run only when opened anyway.
            runOnDemand={true}
            // The model viewer's source on screen is in the address, so a
            // link to one opens on it. Replaced, not pushed: picking a source
            // is a choice within this page, and Back should leave the model.
            sourceName={query.source}
            onSourceChange={(source) => setParam("source", source)}
            givens={query}
            onGivensChange={onGivensChange}
            maxResultSize={512 * 1024}
         />
      </Box>
   );
}
