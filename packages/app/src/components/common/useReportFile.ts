// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { locateReport, useReportListing } from "@malloy-publisher/sdk";
import { useParams } from "react-router-dom";
import { reportPageHref } from "./codeView";
import { usePackageRoute } from "./usePackageRoute";

/**
 * Whether the `.malloy` file on screen is a report, by the package's report
 * listing, as the report's own page decides it. The header's Code view
 * switch and the breadcrumb both read it, so they agree on which files lead
 * back to a report.
 *
 * `settled` is false until the listing has answered; on any route that is
 * not a `.malloy` file it is true at once and `report` is undefined.
 * `report` carries the report's breadcrumb label (its route path, as on its
 * own page) and its page's address on the version on screen.
 *
 * A report whose route itself ends in `.malloy` or `.malloynb`
 * (`report.malloy.malloy`) has no way back: its route opens that other file,
 * not the report (ModelPage), so it is treated as a plain file here.
 */
export function useReportFile(): {
   settled: boolean;
   report: { label: string; href: string } | undefined;
} {
   const params = useParams();
   const environmentName = params.environmentName ?? "";
   const packageName = params.packageName ?? "";
   const route = usePackageRoute({ always: true });
   const path = (route.path ?? "").replace(/\/$/, "");
   const fileRoute =
      environmentName !== "" && packageName !== "" && path.endsWith(".malloy");
   const { reports, settled } = useReportListing(
      environmentName,
      packageName,
      route.versionId,
      fileRoute,
   );
   if (!fileRoute) return { settled: true, report: undefined };
   const label = path.replace(/\.malloy$/, "");
   if (
      !settled ||
      !locateReport(path, reports) ||
      label.endsWith(".malloy") ||
      label.endsWith(".malloynb")
   )
      return { settled, report: undefined };
   return {
      settled,
      report: {
         label,
         href: reportPageHref(
            environmentName,
            packageName,
            route.versionSegment,
            path,
         ),
      },
   };
}
