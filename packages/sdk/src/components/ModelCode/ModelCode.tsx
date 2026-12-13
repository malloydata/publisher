// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Box, Link, Typography } from "@mui/material";
import {
   useEffect,
   useMemo,
   useRef,
   useState,
   type MouseEvent,
   type ReactNode,
} from "react";
import { usePublisherTheme } from "../../theme/ThemeContext";
import { parseResourceUri } from "../../utils/formatting";
import { highlightTokens, type HighlightedToken } from "../highlighter";
import { Loading } from "../Loading";
import { isNotFoundOrForbidden } from "../ModelViewer/httpStatus";
import { useParsedModelText } from "../ModelViewer/modelTextParse";
import { MONO_FONT_FAMILY } from "../ModelViewer/theme";
import { describeApiError, LoadErrorAlert } from "../ModelViewer/ui";
import { useModelSources } from "../ModelViewer/useModelSources";
import {
   declarationLines,
   importLinks,
   segmentLine,
   type LineSegment,
} from "./modelCodeLayout";

export interface ModelCodeProps {
   /** The model file, as `encodeResourceUri` writes it, with an optional `versionId`. */
   resourceUri: string;
   /**
    * Read the file even when the package's `index.malloy` hides it, and its
    * text even when it names a source the package does not publish. For a
    * reader the server lets edit the package; it changes what is shown, never
    * what a query can reach. Without it a hidden file says so.
    */
   includeHiddenFilesAndSources?: boolean;
   /** A source to scroll to and mark, when this file declares it. */
   sourceName?: string;
   /** Where an `import "…"` line's path opens, by the imported file's package path. Without it, no links. */
   importHref?: (modelPath: string) => string | undefined;
   /** Called on a plain click of an import link, for a host that routes in-app; the browser follows it otherwise. */
   onNavigate?: (href: string, event: MouseEvent) => void;
}

/**
 * A model file's Malloy, read-only and highlighted, as the server holds it.
 * Each `import` path links to that file's code, and `sourceName`'s declaration
 * is scrolled to and marked. Nothing here runs a query.
 */
export function ModelCode({
   resourceUri,
   includeHiddenFilesAndSources = false,
   sourceName,
   importHref,
   onNavigate,
}: ModelCodeProps) {
   const { environmentName, packageName, modelPath, versionId } =
      parseResourceUri(resourceUri);
   const { sourceText, isLoading, isLoadingError, error, refetch } =
      useModelSources(
         environmentName,
         packageName,
         modelPath,
         versionId,
         true,
         includeHiddenFilesAndSources,
      );
   if (isLoading) return <Loading text="Fetching code..." />;
   if (isLoadingError) {
      if (!includeHiddenFilesAndSources && isNotFoundOrForbidden(error))
         return (
            <CodeNote testId="model-code-off-surface">
               This file is not on the package&apos;s published surface, so its
               code is not shown here.
            </CodeNote>
         );
      return (
         <LoadErrorAlert
            message={describeApiError("Could not read this file", error)}
            onRetry={() => void refetch()}
         />
      );
   }
   if (sourceText === undefined)
      return (
         <CodeNote testId="model-code-withheld">
            {includeHiddenFilesAndSources
               ? "This server does not send a model file's text."
               : "This file's text is not shown: it names a source the package does not publish."}
         </CodeNote>
      );
   return (
      <CodeLines
         text={sourceText}
         modelPath={modelPath}
         sourceName={sourceName}
         importHref={importHref}
         onNavigate={onNavigate}
      />
   );
}

function CodeNote({
   children,
   testId,
}: {
   children: ReactNode;
   testId: string;
}) {
   return (
      <Typography
         variant="body2"
         color="text.secondary"
         data-testid={testId}
         sx={{ py: 2 }}
      >
         {children}
      </Typography>
   );
}

function CodeLines({
   text,
   modelPath,
   sourceName,
   importHref,
   onNavigate,
}: {
   text: string;
   modelPath: string;
   sourceName?: string;
   importHref?: (modelPath: string) => string | undefined;
   onNavigate?: (href: string, event: MouseEvent) => void;
}) {
   const { mode } = usePublisherTheme();
   const source = useMemo(() => text.replace(/\r\n/g, "\n"), [text]);
   const lines = useMemo(() => source.split("\n"), [source]);
   const [tokens, setTokens] = useState<HighlightedToken[][] | undefined>();
   useEffect(() => {
      let live = true;
      setTokens(undefined);
      highlightTokens(source, "malloy", mode)
         .then((out) => live && setTokens(out))
         .catch(() => live && setTokens(undefined));
      return () => {
         live = false;
      };
   }, [source, mode]);
   const { parsed, pending } = useParsedModelText(source);
   const links = useMemo(() => {
      const byLine = new Map<
         number,
         { start: number; end: number; href: string }[]
      >();
      if (!importHref) return byLine;
      for (const link of importLinks(parsed, modelPath)) {
         const href = importHref(link.target);
         if (!href) continue;
         const onLine = byLine.get(link.line) ?? [];
         onLine.push({ ...link, href });
         byLine.set(link.line, onLine);
      }
      return byLine;
   }, [parsed, modelPath, importHref]);
   const declared = declarationLines(parsed, sourceName);
   const first = useRef<HTMLDivElement>(null);
   useEffect(() => {
      first.current?.scrollIntoView?.({ block: "start" });
   }, [declared?.first]);

   const marked = (line: number) =>
      declared !== undefined && line >= declared.first && line <= declared.last;
   return (
      // Set once the highlighted lines replace the plain ones, which redraws
      // every line: a test waits for it before holding an element.
      <Box
         data-testid="model-code"
         data-highlighted={tokens ? true : undefined}
      >
         {sourceName && parsed && !declared && !pending && (
            <CodeNote testId="model-code-not-declared">
               <Box component="span" sx={{ fontFamily: MONO_FONT_FAMILY }}>
                  {sourceName}
               </Box>{" "}
               is not declared in this file.
            </CodeNote>
         )}
         <Box
            component="pre"
            sx={{
               m: 0,
               py: 1,
               fontFamily: MONO_FONT_FAMILY,
               fontSize: "0.8rem",
               lineHeight: 1.6,
               overflowX: "auto",
               border: "1px solid",
               borderColor: "divider",
               borderRadius: 1,
               bgcolor: "background.paper",
            }}
         >
            {lines.map((line, i) => (
               <Box
                  key={i}
                  ref={declared?.first === i ? first : undefined}
                  data-line={i + 1}
                  data-marked={marked(i) || undefined}
                  sx={{
                     display: "flex",
                     scrollMarginTop: 16,
                     ...(marked(i) && {
                        bgcolor: "action.hover",
                        boxShadow: (t) =>
                           `inset 3px 0 0 ${t.palette.primary.main}`,
                     }),
                  }}
               >
                  <Box
                     component="span"
                     aria-hidden
                     sx={{
                        flexShrink: 0,
                        width: "3.5em",
                        pr: 2,
                        textAlign: "right",
                        color: "text.disabled",
                        userSelect: "none",
                     }}
                  >
                     {i + 1}
                  </Box>
                  <Box component="span" sx={{ whiteSpace: "pre", pr: 2 }}>
                     <LineText
                        segments={segmentLine(
                           tokens?.[i] ?? [{ content: line }],
                           links.get(i),
                        )}
                        onNavigate={onNavigate}
                     />
                  </Box>
               </Box>
            ))}
         </Box>
      </Box>
   );
}

/** A line's segments, the linked ones gathered into one link. */
function LineText({
   segments,
   onNavigate,
}: {
   segments: LineSegment[];
   onNavigate?: (href: string, event: MouseEvent) => void;
}) {
   const out: ReactNode[] = [];
   for (let i = 0; i < segments.length; ) {
      const href = segments[i].href;
      if (!href) {
         out.push(<Token key={i} token={segments[i]} />);
         i++;
         continue;
      }
      const run: LineSegment[] = [];
      const key = i;
      while (i < segments.length && segments[i].href === href)
         run.push(segments[i++]);
      out.push(
         <Link
            key={key}
            href={href}
            data-testid="model-code-import"
            onClick={(event) => {
               // A modified or non-primary click (a new tab, a new window)
               // is the browser's to follow, not the host's.
               if (
                  !onNavigate ||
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
            {run.map((token, j) => (
               <Token key={j} token={token} />
            ))}
         </Link>,
      );
   }
   return <>{out}</>;
}

function Token({ token }: { token: HighlightedToken }) {
   const style = token.fontStyle ?? 0;
   return (
      <span
         style={{
            color: token.color,
            fontStyle: style & 1 ? "italic" : undefined,
            fontWeight: style & 2 ? "bold" : undefined,
         }}
      >
         {token.content}
      </span>
   );
}
