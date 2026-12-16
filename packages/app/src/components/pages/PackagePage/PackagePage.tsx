// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { useMemo } from "react";
import { Navigate, useLocation, useNavigate } from "react-router-dom";
import { logReportEvent } from "../../../utils/consoleTelemetry";
import { codeViewHref, codeViewRead } from "../../common/codeView";
import { documentPath } from "../../common/documentRoutes";
import { LATEST_SEGMENT, packagePath } from "../../common/packageRoute";
import { usePackageLinkNavigate } from "../../common/usePackageLinkNavigate";
import { usePackageRoute } from "../../common/usePackageRoute";
import { useHiddenFilesAccepted } from "../../common/useHiddenFilesAccepted";
import { useWatchedEnvironment } from "../../common/useWatchedEnvironment";
import {
   encodeResourceUri,
   Loading,
   Package,
   useRouterClickHandler,
} from "@malloy-publisher/sdk";

function PackagePage() {
   const route = usePackageRoute({ always: true });
   const {
      environmentName,
      packageName,
      versionSegment,
      versionId,
      versioned,
   } = route;
   // The Models list names the files the package hides only where the Code
   // view would show them, and a hidden file opens there.
   const watched = useWatchedEnvironment(environmentName, true);
   const accepted = useHiddenFilesAccepted();
   const hiddenFiles = codeViewRead({ ...route, watched, accepted });
   const { search } = useLocation();
   const routerNavigate = useRouterClickHandler();
   const replaceNavigate = useNavigate();
   // Every link the package page builds points inside the package without a
   // version; here it learns the one on screen, so a pinned version stays
   // pinned from the page to its reports, models and apps.
   const navigate = usePackageLinkNavigate(
      environmentName ?? "",
      packageName ?? "",
      versionSegment,
   );
   // What the New report dialog created, or why it could not.
   const onEvent = useMemo(
      () =>
         logReportEvent({
            environmentName: environmentName ?? "",
            packageName: packageName ?? "",
         }),
      [environmentName, packageName],
   );
   if (!environmentName) {
      return (
         <div>
            <h2>Missing environment name</h2>
         </div>
      );
   } else if (!packageName) {
      return (
         <div>
            <h2>Missing package name</h2>
         </div>
      );
   }
   // A versioned package's bare route is its latest version's: say so in the
   // URL, as `/<env>/<pkg>/latest`. A replace, since canonicalizing an address
   // is not a step to go back to.
   if (versioned && versionSegment === undefined) {
      return (
         <Navigate
            to={`${packagePath(environmentName, packageName, LATEST_SEGMENT)}${search}`}
            replace
         />
      );
   }
   // Waits for the rule, so the Models list does not grow under the reader.
   if (!hiddenFiles.ready) return <Loading text="Loading package..." />;
   const resourceUri = encodeResourceUri({
      environmentName,
      packageName,
      versionId,
   });
   return (
      <Package
         onClickPackageFile={navigate}
         includeHiddenFilesAndSources={hiddenFiles.includeHiddenFilesAndSources}
         onOpenModel={({ path, isHidden }, event) =>
            isHidden
               ? routerNavigate(
                    codeViewHref(
                       environmentName,
                       packageName,
                       versionSegment,
                       path,
                    ),
                    event,
                 )
               : navigate(`/${environmentName}/${packageName}/${path}`, event)
         }
         // The Console decides where reading and editing live: the
         // report's path route, and the builder at that route with `?edit`.
         onOpenDocument={({ path, mode }, event) =>
            navigate(
               documentPath(environmentName, packageName, path, mode),
               event,
            )
         }
         onSelectVersion={(id, event) =>
            routerNavigate(packagePath(environmentName, packageName, id), event)
         }
         // The version on screen was archived or deleted: its address is
         // replaced, so Back does not return to a version that is gone.
         onReplaceVersion={(id) =>
            replaceNavigate(
               packagePath(environmentName, packageName, id ?? LATEST_SEGMENT),
               { replace: true },
            )
         }
         resourceUri={resourceUri}
         onEvent={onEvent}
      />
   );
}
export default PackagePage;
