// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useServer } from "@malloy-publisher/sdk";
import Box from "@mui/material/Box";
import Link from "@mui/material/Link";
import Typography from "@mui/material/Typography";
import { useQuery } from "@tanstack/react-query";
import { Fragment, type MouseEvent } from "react";
import { MONO_FONT_FAMILY } from "../../../theme/colors";

/** The file whose exports are what the package publishes. */
export const PUBLISHED_FILE = "index.malloy";

/**
 * The published sources to offer for a private file: those it declares,
 * when the published file exports any of them; otherwise every published
 * source, since the file only feeds them (a base source a published one
 * extends, say). In the published file's order.
 */
export function publishedSourcesFor(
   declared: ReadonlyArray<string>,
   published: ReadonlyArray<string>,
): string[] {
   const own = published.filter((name) => declared.includes(name));
   return own.length > 0 ? own : [...published];
}

/**
 * The published file's Model view, open on `source`, carrying the private
 * page's query string: its givens filter the published sources the same way,
 * so following the link keeps the values the reader set. Only `source` is
 * replaced.
 */
export function publishedSourceHref(
   publishedPath: string,
   search: string,
   source: string,
): string {
   const query = new URLSearchParams(search);
   query.set("source", source);
   return `${publishedPath}?${query.toString()}`;
}

export type PrivateFile =
   | { state: "loading" }
   /** Not a hidden file, or it could not be told: the Model view opens as before. */
   | { state: "public" }
   | { state: "private"; sources: string[] };

const sourceNames = (sourceInfos: string[] | undefined): string[] =>
   (sourceInfos ?? []).flatMap((info) => {
      try {
         const name = (JSON.parse(info) as { name?: unknown }).name;
         return typeof name === "string" ? [name] : [];
      } catch {
         return [];
      }
   });

/**
 * Whether `modelPath` is a file the package's `index.malloy` hides, and if so
 * which published sources to point at. Asked only while `enabled`: the caller
 * may read hidden files (`codeViewRead`). It reads; it changes nothing a query
 * can reach. A failed read answers `public`, so the Model view shows its own
 * error rather than this page guessing.
 */
export function usePrivateFile(args: {
   environmentName: string | undefined;
   packageName: string | undefined;
   modelPath: string | undefined;
   versionId: string | undefined;
   enabled: boolean;
}): PrivateFile {
   const { environmentName, packageName, modelPath, versionId, enabled } = args;
   const { apiClients, server } = useServer();
   const query = useQuery({
      queryKey: [
         "private-file",
         server,
         environmentName,
         packageName,
         versionId,
         modelPath,
      ],
      queryFn: async (): Promise<PrivateFile> => {
         const env = environmentName ?? "";
         const pkg = packageName ?? "";
         const path = modelPath ?? "";
         try {
            const listed = await apiClients.models.listModels(
               env,
               pkg,
               versionId,
               true,
            );
            const file = listed.data.find((model) => model.path === path);
            if (file?.isHidden !== true) return { state: "public" };
            const [published, own] = await Promise.all([
               apiClients.models.getModel(
                  env,
                  pkg,
                  PUBLISHED_FILE,
                  versionId,
                  undefined,
                  undefined,
                  ["sourceInfos"],
               ),
               apiClients.models.getModel(
                  env,
                  pkg,
                  path,
                  versionId,
                  true,
                  undefined,
                  ["sourceInfos"],
               ),
            ]);
            return {
               state: "private",
               sources: publishedSourcesFor(
                  sourceNames(own.data.sourceInfos),
                  sourceNames(published.data.sourceInfos),
               ),
            };
         } catch {
            return { state: "public" };
         }
      },
      enabled: enabled && !!environmentName && !!packageName && !!modelPath,
   });
   if (!enabled) return { state: "public" };
   return query.data ?? { state: "loading" };
}

/**
 * The line above a private file's Model view. The file's author browses and
 * runs it like any other file (the page reads it with the hidden-files flag);
 * this says that people and agents outside the package cannot, and links to
 * each published source they query instead.
 */
export function PrivateModelNote({
   sources,
   sourceHref,
   onNavigate,
}: {
   sources: ReadonlyArray<string>;
   /** The published file's Model view, open on `source`. */
   sourceHref: (source: string) => string;
   onNavigate: (href: string, event: MouseEvent) => void;
}) {
   return (
      <Box
         data-testid="private-model-note"
         sx={{ maxWidth: "1200px", mx: "auto", mb: 1 }}
      >
         <Typography variant="body2" color="text.secondary">
            This file is private to the package: people and agents outside it
            query its sources through{" "}
            <Box component="span" sx={{ fontFamily: MONO_FONT_FAMILY }}>
               {PUBLISHED_FILE}
            </Box>
            {sources.length > 0 ? ": " : "."}
            {sources.map((source, index) => {
               const href = sourceHref(source);
               return (
                  <Fragment key={source}>
                     {index > 0 && " · "}
                     <Link
                        href={href}
                        sx={{ fontFamily: MONO_FONT_FAMILY }}
                        onClick={(event) => {
                           // A modified or non-primary click (a new tab, a
                           // new window) is the browser's to follow; a plain
                           // one is routed here, once.
                           if (
                              event.button !== 0 ||
                              event.metaKey ||
                              event.ctrlKey ||
                              event.shiftKey ||
                              event.altKey
                           )
                              return;
                           event.preventDefault();
                           onNavigate(href, event);
                        }}
                     >
                        {source}
                     </Link>
                  </Fragment>
               );
            })}
         </Typography>
      </Box>
   );
}
