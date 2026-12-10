// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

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
 * How the Code view reads its file's text, from the package route. It waits
 * for the version listing, since until then whether the package may be
 * written is unknown. It asks for the text the package's surface hides
 * (`includeHiddenFilesAndSources`) only for a package whose files may be
 * written: an unversioned, watch-mounted package, where the reader is the
 * package's author. A published version shows only what it publishes.
 */
export function codeViewRead(route: { listed: boolean; writable: boolean }): {
   ready: boolean;
   includeHiddenFilesAndSources: boolean;
} {
   return {
      ready: route.listed,
      includeHiddenFilesAndSources: route.listed && route.writable,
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
