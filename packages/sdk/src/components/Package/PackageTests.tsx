// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Box, Button, Stack, Typography } from "@mui/material";
import { useState } from "react";
import type { TestResultRecord } from "../../client";
import { useQueryWithApiError } from "../../hooks/useQueryWithApiError";
import { parseResourceUri } from "../../utils/formatting";
import { PackageSection } from "../PackageSection";
import { useServer } from "../ServerProvider";
import { MONO_FONT_FAMILY } from "../styles";

/**
 * The tests written on a package's model (`#(test)` notes), as its last
 * data run left them: what is failing first, each with what failed, what it
 * means and where it is written, and the passing ones folded away. Shown
 * only once a run has recorded results.
 */
export function PackageTests({ resourceUri }: { resourceUri: string }) {
   const { apiClients } = useServer();
   const { environmentName, packageName, versionId } =
      parseResourceUri(resourceUri);
   const [showPassing, setShowPassing] = useState(false);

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
   });

   const results = resultsQuery.data?.data?.results ?? [];
   if (results.length === 0) return null;

   // Errors before warnings: what fails CI is what to fix first.
   const failing = results
      .filter((r) => isFailing(r))
      .sort(
         (a, b) =>
            Number(a.severity === "warn") - Number(b.severity === "warn") ||
            a.name.localeCompare(b.name),
      );
   const notRun = results.filter((r) => r.status === "not_run");
   const rest = results.filter((r) => !isFailing(r) && r.status !== "not_run");
   const lastRun = results
      .map((r) => r.ranAt)
      .sort()
      .at(-1);

   const summary = [
      failing.length > 0 && `${failing.length} failing`,
      notRun.length > 0 && `${notRun.length} not run`,
      `${rest.filter((r) => r.status === "passed").length} passing`,
   ]
      .filter(Boolean)
      .join(", ");

   return (
      <PackageSection
         title="Tests"
         count={results.length}
         description={`The #(test) checks written on this model. ${summary}${lastRun ? `, as of ${formatWhen(lastRun)}` : ""}.`}
      >
         <Stack sx={{ gap: 1 }}>
            {[...failing, ...notRun].map((r) => (
               <TestRow key={r.name} result={r} />
            ))}
            {rest.length > 0 && (
               <Box>
                  <Button
                     size="small"
                     aria-expanded={showPassing}
                     onClick={() => setShowPassing((open) => !open)}
                     sx={{ px: 0.5, color: "text.secondary" }}
                  >
                     {showPassing ? "Hide" : "Show"} {rest.length} passing
                  </Button>
                  {showPassing && (
                     <Stack sx={{ gap: 0.5, pt: 0.5 }}>
                        {rest.map((r) => (
                           <Stack
                              key={r.name}
                              direction="row"
                              alignItems="center"
                              sx={{ gap: 1, pl: 0.5 }}
                           >
                              <Dot color={dotColor(r)} />
                              <Typography
                                 variant="body2"
                                 sx={{ fontFamily: MONO_FONT_FAMILY }}
                              >
                                 {r.name}
                              </Typography>
                              {r.status !== "passed" && (
                                 <Typography
                                    variant="caption"
                                    color="text.secondary"
                                 >
                                    {STATUS_WORDS[r.status] ?? r.status}
                                 </Typography>
                              )}
                           </Stack>
                        ))}
                     </Stack>
                  )}
               </Box>
            )}
         </Stack>
      </PackageSection>
   );
}

function TestRow({ result: r }: { result: TestResultRecord }) {
   return (
      <Box
         sx={{
            border: 1,
            borderColor: "divider",
            borderLeft: 3,
            borderLeftColor: dotColor(r),
            borderRadius: 1,
            px: 2,
            py: 1.25,
         }}
      >
         <Stack
            direction="row"
            alignItems="baseline"
            justifyContent="space-between"
            sx={{ gap: 2 }}
         >
            <Typography
               variant="body2"
               sx={{ fontFamily: MONO_FONT_FAMILY, fontWeight: 600 }}
            >
               {r.name}
            </Typography>
            <Typography variant="caption" color="text.secondary">
               {r.status === "not_run"
                  ? "Not run"
                  : r.severity === "warn"
                    ? "Failing, warning"
                    : "Failing"}
            </Typography>
         </Stack>
         <Typography variant="body2" sx={{ mt: 0.25 }}>
            {outcome(r)}
         </Typography>
         {r.description && (
            <Typography variant="body2" color="text.secondary">
               {r.description}
            </Typography>
         )}
         <Stack direction="row" sx={{ gap: 2, mt: 0.5, flexWrap: "wrap" }}>
            {r.model && (
               <Typography
                  variant="caption"
                  color="text.secondary"
                  sx={{ fontFamily: MONO_FONT_FAMILY }}
               >
                  {r.model}
                  {r.line ? `:${r.line}` : ""}
               </Typography>
            )}
            {r.affects.length > 0 && (
               <Typography variant="caption" color="text.secondary">
                  Affects {r.affects.join(", ")}
               </Typography>
            )}
         </Stack>
      </Box>
   );
}

const STATUS_WORDS: Record<string, string> = {
   xfailed: "expected to fail",
   skipped: "skipped",
   not_applicable: "not published",
};

function isFailing(r: TestResultRecord): boolean {
   return (
      r.status === "failed" || r.status === "xpassed" || r.status === "invalid"
   );
}

/** What happened, without the status word the row already shows. */
function outcome(r: TestResultRecord): string {
   const text = r.message.replace(/^(failed|did not run)(: | )?/, "");
   if (r.status === "not_run") return `Did not run ${text}`.trim();
   return text.charAt(0).toUpperCase() + text.slice(1);
}

function dotColor(r: TestResultRecord): string {
   if (r.status === "passed" || r.status === "xfailed") return "success.main";
   if (r.status === "not_run" || r.status === "skipped") return "text.disabled";
   if (r.status === "not_applicable") return "text.disabled";
   return r.severity === "warn" ? "warning.main" : "error.main";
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
