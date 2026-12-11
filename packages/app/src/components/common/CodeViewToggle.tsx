// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   locateReport,
   SecondaryButton,
   useReportListing,
} from "@malloy-publisher/sdk";
import CodeIcon from "@mui/icons-material/Code";
import ToggleButton from "@mui/material/ToggleButton";
import ToggleButtonGroup from "@mui/material/ToggleButtonGroup";
import { useLocation, useNavigate, useParams } from "react-router-dom";
import { isCodeSearch, withCodeView, withoutCodeView } from "./codeView";
import { isEditSearch } from "./documentRoutes";
import { usePackageRoute } from "./usePackageRoute";

/**
 * The header's way to a file's Malloy. On a `.malloy` file's page, a Model /
 * Code switch between its Model view and its read-only Code view, whichever
 * model page the server shows. On a report's page, "View code", which opens
 * the report's file in the Code view. Absent everywhere else, and in the
 * report builder, whose own bar takes this slot.
 */
export function CodeViewToggle() {
   const { pathname, search } = useLocation();
   const navigate = useNavigate();
   const params = useParams();
   const environmentName = params.environmentName ?? "";
   const packageName = params.packageName ?? "";
   const route = usePackageRoute({ always: true });
   const path = (route.path ?? "").replace(/\/$/, "");
   const inPackage = environmentName !== "" && packageName !== "";
   const fileRoute = inPackage && path.endsWith(".malloy");
   const reportShaped =
      inPackage &&
      path !== "" &&
      !/\.malloy(nb)?$/.test(path) &&
      !isEditSearch(search);
   const { reports, settled } = useReportListing(
      environmentName,
      packageName,
      route.versionId,
      reportShaped,
   );
   const page = pathname.replace(/\/$/, "");

   if (fileRoute) {
      const code = isCodeSearch(search);
      return (
         <ToggleButtonGroup
            value={code ? "code" : "model"}
            exclusive
            size="small"
            aria-label="Show the file as"
            onChange={(_, next) => {
               // Clicking the active button sends null: nothing to change.
               if (next === "code" && !code)
                  navigate(`${page}${withCodeView(search)}`);
               if (next === "model" && code)
                  navigate(`${page}${withoutCodeView(search)}`);
            }}
            sx={{
               "& .MuiToggleButton-root": { textTransform: "none", py: 0.25 },
            }}
         >
            <ToggleButton value="model">Model</ToggleButton>
            <ToggleButton value="code">Code</ToggleButton>
         </ToggleButtonGroup>
      );
   }
   if (!reportShaped || !settled || !locateReport(`${path}.malloy`, reports))
      return null;
   return (
      <SecondaryButton
         label="View code"
         icon={<CodeIcon />}
         // The report's givens stay behind: the file's page reads none of them.
         onClick={() => navigate(`${page}.malloy${withCodeView("")}`)}
      />
   );
}
