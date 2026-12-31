// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { reportRoutePath } from "@malloy-publisher/sdk";
import { packagePath } from "./packageRoute";

/**
 * A model file's Code view is its Model view's route with `?view=code`, so a
 * link to it keeps the source (`?source=`) and the given values beside it.
 */
const VIEW_PARAM = "view";
const CODE = "code";

/** Whether a location's search string asks for the Code view. */
export const isCodeSearch = (search: string): boolean =>
   new URLSearchParams(search).get(VIEW_PARAM) === CODE;

/** `search` asking for the Code view, every other parameter kept. */
export const withCodeView = (search: string): string => {
   const params = new URLSearchParams(search);
   params.set(VIEW_PARAM, CODE);
   return `?${params.toString()}`;
};

/** `search` asking for the Model view: `""` when nothing else is left. */
export const withoutCodeView = (search: string): string => {
   const params = new URLSearchParams(search);
   params.delete(VIEW_PARAM);
   const rest = params.toString();
   return rest === "" ? "" : `?${rest}`;
};

/**
 * How the Code view reads its file's text. It waits until it knows whether
 * the package is being edited locally (the version listing and the server's
 * watch status) and whether the server accepts the hidden text at all (its
 * `rest.includeHiddenFilesAndSources` setting, from `/status`). It asks for the
 * text the package's surface hides (`includeHiddenFilesAndSources`) only when
 * the server accepts it, for a package that has no versions and sits in the
 * environment the server watches, which mounts the package from its source
 * folder, so the reader is the package's author. A package with no
 * versions that is not watched (one installed from a location by an earlier
 * release, say) is not editable, and shows only what it publishes, as a
 * published version does. If the watch status cannot be read, it is taken as
 * not watched.
 *
 * The package page lists the hidden files under the same rule, so it names a
 * file only where the Code view can open it.
 */
export function codeViewRead(route: {
   listed: boolean;
   writable: boolean;
   /** Whether the package's environment is the watched one; undefined until known. */
   watched: boolean | undefined;
   /** Whether the server accepts includeHiddenFilesAndSources; undefined until known. */
   accepted: boolean | undefined;
}): {
   ready: boolean;
   includeHiddenFilesAndSources: boolean;
} {
   const ready =
      route.listed &&
      route.watched !== undefined &&
      route.accepted !== undefined;
   return {
      ready,
      includeHiddenFilesAndSources:
         ready &&
         route.writable &&
         route.watched === true &&
         route.accepted === true,
   };
}

/** The Code view of another file of the package, on the version on screen. */
export function codeViewHref(
   environmentName: string,
   packageName: string,
   versionSegment: string | undefined,
   modelPath: string,
): string {
   const path = modelPath.split("/").map(encodeURIComponent).join("/");
   return `${packagePath(environmentName, packageName, versionSegment)}/${path}${withCodeView("")}`;
}

/**
 * The way back from a report's file to the report: its route on the version
 * on screen, which is the file's path without `.malloy` (`reportRoutePath`).
 * The Code view's `source` and given values stay behind: the report reads
 * its givens from its own controls, and "View code" carried none over.
 */
export function reportPageHref(
   environmentName: string,
   packageName: string,
   versionSegment: string | undefined,
   reportPath: string,
): string {
   return `${packagePath(environmentName, packageName, versionSegment)}/${reportRoutePath(reportPath)}`;
}
