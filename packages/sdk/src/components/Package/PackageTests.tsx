// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import ExpandMoreIcon from "@mui/icons-material/ExpandMore";
import {
   Alert,
   Box,
   Button,
   ButtonBase,
   Collapse,
   Stack,
   Typography,
} from "@mui/material";
import { useState } from "react";
import type { TestResultRecord } from "../../client";
import { useQueryWithApiError } from "../../hooks/useQueryWithApiError";
import { parseResourceUri } from "../../utils/formatting";
import { PackageSection } from "../PackageSection";
import { useServer } from "../ServerProvider";
import { MONO_FONT_FAMILY } from "../styles";

/**
 * The tests written on a package's model (`#(test)` notes), as its last data
 * run left them: one row per test with a status dot, failing first, each row
 * opening to what failed, what it means, where it is written and what it
 * affects. Shown only once a run has recorded results, and read again each
 * minute while the page is open, so a run that finishes meanwhile shows. The
 * package's test warnings are left to this section (PackageProblems), so when
 * it has some and the results read fails, this says so instead of showing
 * nothing.
 */

/** How often an open package page reads its tests' results again. */
const RESULTS_REFRESH_MS = 60_000;
export function PackageTests({
   resourceUri,
   hasTestWarnings = false,
}: {
   resourceUri: string;
   /** The package carries test warnings, which PackageProblems leaves to this section. */
   hasTestWarnings?: boolean;
}) {
   const { apiClients } = useServer();
   const { environmentName, packageName, versionId } =
      parseResourceUri(resourceUri);
   const [open, setOpen] = useState<string | null>(null);

   const resultsQuery = useQueryWithApiError({
      queryKey: ["test-results", environmentName, packageName, versionId],
      queryFn: ({ signal }) =>
         apiClients.tests.getTestResults(
            environmentName,
            packageName!,
            versionId,
            { signal },
         ),
      enabled: Boolean(packageName),
      refetchInterval: RESULTS_REFRESH_MS,
      refetchIntervalInBackground: false,
   });

   const results = resultsQuery.data?.data?.results ?? [];
   if (results.length === 0) {
      // A failed read hides something only when the package has test
      // warnings: then say so, rather than drop them silently.
      if (!resultsQuery.isError || !hasTestWarnings) return null;
      return (
         <PackageSection title="Tests">
            <Alert
               severity="warning"
               action={
                  <Button
                     size="small"
                     color="inherit"
                     onClick={() => void resultsQuery.refetch()}
                  >
                     Retry
                  </Button>
               }
            >
               The tests&apos; results could not be read.
            </Alert>
         </PackageSection>
      );
   }

   const sorted = [...results].sort(
      (a, b) => rank(a) - rank(b) || a.name.localeCompare(b.name),
   );
   const failed = results.filter(
      (r) => isFailing(r) && r.severity !== "warn",
   ).length;
   const warnings = results.filter(
      (r) => isFailing(r) && r.severity === "warn",
   ).length;
   const notRun = results.filter((r) => r.status === "not_run").length;
   const passed = results.filter(
      (r) => r.status === "passed" || r.status === "xfailed",
   ).length;
   const lastRun = results
      .map((r) => r.ranAt)
      .sort()
      .at(-1);
   const summary = [
      failed > 0 && `${failed} failed`,
      warnings > 0 && `${warnings} ${warnings === 1 ? "warning" : "warnings"}`,
      notRun > 0 && `${notRun} not run`,
      `${passed} passed`,
   ]
      .filter(Boolean)
      .join(", ");

   return (
      <PackageSection
         title="Tests"
         count={results.length}
         description={`${summary}${lastRun ? `. Last run ${formatWhen(lastRun)}` : ""}.`}
      >
         <Box
            component="ul"
            sx={{
               m: 0,
               p: 0,
               listStyle: "none",
               border: 1,
               borderColor: "divider",
               borderRadius: 1,
            }}
         >
            {sorted.map((r, i) => (
               <TestRow
                  key={r.name}
                  result={r}
                  first={i === 0}
                  open={open === r.name}
                  onToggle={() => setOpen(open === r.name ? null : r.name)}
               />
            ))}
         </Box>
      </PackageSection>
   );
}

function TestRow({
   result: r,
   first,
   open,
   onToggle,
}: {
   result: TestResultRecord;
   first: boolean;
   open: boolean;
   onToggle: () => void;
}) {
   return (
      <Box
         component="li"
         sx={{ borderTop: first ? 0 : 1, borderColor: "divider" }}
      >
         <ButtonBase
            onClick={onToggle}
            aria-expanded={open}
            sx={{
               width: "100%",
               justifyContent: "flex-start",
               gap: 1.5,
               px: 2,
               py: 1,
               textAlign: "left",
               "&:hover": { bgcolor: "action.hover" },
            }}
         >
            <Dot color={dotColor(r)} />
            <Typography
               variant="body2"
               sx={{ fontFamily: MONO_FONT_FAMILY, flexGrow: 1 }}
            >
               {r.name}
            </Typography>
            <Typography variant="body2" color="text.secondary" noWrap>
               {short(r)}
            </Typography>
            <ExpandMoreIcon
               fontSize="small"
               sx={{
                  color: "text.secondary",
                  transform: open ? "rotate(180deg)" : "none",
                  transition: "transform 150ms",
               }}
            />
         </ButtonBase>
         <Collapse in={open} unmountOnExit>
            <Stack sx={{ gap: 0.5, px: 2, pb: 1.5, pl: 4.5 }}>
               {r.description && (
                  <Typography variant="caption" color="text.secondary">
                     {r.description}
                  </Typography>
               )}
               {r.expected && r.actual ? (
                  <>
                     {(r.settings ?? []).map((d) => (
                        <Detail key={d.label} label={d.label}>
                           {d.value}
                        </Detail>
                     ))}
                     <Detail label="Expected">{r.expected}</Detail>
                     <Detail label="Actual">{r.actual}</Detail>
                     {(r.status === "xpassed" || r.status === "xfailed") && (
                        <Detail label="Result">{outcome(r)}</Detail>
                     )}
                  </>
               ) : (
                  <Detail label="Result">{outcome(r)}</Detail>
               )}
               <Detail label="Location">
                  <Box component="span" sx={{ fontFamily: MONO_FONT_FAMILY }}>
                     {r.model ?? "the model"}
                     {r.line ? `:${r.line}` : ""}
                  </Box>
               </Detail>
               {r.affects.length > 0 && (
                  <Detail label="Affects">{r.affects.join(", ")}</Detail>
               )}
            </Stack>
         </Collapse>
      </Box>
   );
}

function Detail({
   label,
   children,
}: {
   label: string;
   children: React.ReactNode;
}) {
   return (
      <Typography
         variant="caption"
         color="text.secondary"
         component="div"
         sx={{ display: "grid", gridTemplateColumns: "72px 1fr", gap: 1 }}
      >
         <Box component="span" sx={{ fontWeight: 600 }}>
            {label}
         </Box>
         <Box component="span">{children}</Box>
      </Typography>
   );
}

/** Failing errors, failing warnings, not run, then the rest. */
function rank(r: TestResultRecord): number {
   if (isFailing(r)) return r.severity === "warn" ? 1 : 0;
   if (r.status === "not_run") return 2;
   return 3;
}

function isFailing(r: TestResultRecord): boolean {
   return (
      r.status === "failed" || r.status === "xpassed" || r.status === "invalid"
   );
}

/** The row's one word. */
function short(r: TestResultRecord): string {
   switch (r.status) {
      case "passed":
      case "xfailed":
         return "Passed";
      case "skipped":
         return "Skipped";
      case "not_applicable":
         return "Not published";
      case "not_run":
         return "Not run";
      default:
         return r.severity === "warn" ? "Warning" : "Failed";
   }
}

/** What happened, without the status word the row already shows. */
function outcome(r: TestResultRecord): string {
   const text = r.message.replace(/^(failed|did not run|passed)(: | )?/, "");
   if (r.status === "not_run") return `Did not run ${text}`.trim();
   if (r.status === "passed") return "Passed on the last run.";
   return text.charAt(0).toUpperCase() + text.slice(1);
}

function dotColor(r: TestResultRecord): string {
   if (r.status === "passed" || r.status === "xfailed") return "success.main";
   if (
      r.status === "not_run" ||
      r.status === "skipped" ||
      r.status === "not_applicable"
   )
      return "text.disabled";
   // Amber, not the theme's orange, so a warning reads apart from a failure.
   return r.severity === "warn" ? "#E5A50A" : "error.main";
}

function Dot({ color }: { color: string }) {
   return (
      <Box
         sx={{
            width: 8,
            height: 8,
            borderRadius: "50%",
            bgcolor: color,
            flexShrink: 0,
         }}
      />
   );
}

function formatWhen(iso: string): string {
   const date = new Date(iso);
   return Number.isNaN(date.getTime())
      ? iso
      : date.toLocaleString(undefined, {
           dateStyle: "medium",
           timeStyle: "short",
        });
}
