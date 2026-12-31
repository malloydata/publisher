// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import CloseIcon from "@mui/icons-material/Close";
import {
   Box,
   Chip,
   Dialog,
   DialogContent,
   DialogTitle,
   IconButton,
   Stack,
   Table,
   TableBody,
   TableCell,
   TableHead,
   TableRow,
   Typography,
} from "@mui/material";
import { BuildPlan, Materialization } from "../../client";
import { Loading, LOADING_COPY } from "../Loading";
import { MONO_FONT_FAMILY } from "../styles";
import ManifestView from "./ManifestView";
import SectionLabel from "./SectionLabel";
import TriggerLabel from "./TriggerLabel";
import {
   formatDuration,
   formatTimestamp,
   isActiveStatus,
   parseMetadata,
   failedSourcesOf,
   omittedFilesOf,
   refusedSourcesOf,
   type RunRefusal,
   sourcesSummary,
   runColor,
   runLabel,
} from "./utils";

/**
 * The package's current build plan (GET …/build-plan), shown for context. It
 * is a property of the package version, not the historical run. A ready plan
 * is null for a package with no materialized sources, which is why the section
 * renders an empty state rather than disappearing; a plan the server could not
 * produce is `unavailable`, which must not read as that empty state.
 */
export type BuildPlanState =
   | { status: "loading" }
   | { status: "unavailable" }
   | { status: "ready"; plan: BuildPlan | null };

type MaterializationDetailDialogProps = {
   materialization: Materialization | null;
   buildPlan: BuildPlanState;
   onClose: () => void;
};

export default function MaterializationDetailDialog({
   materialization,
   buildPlan,
   onClose,
}: MaterializationDetailDialogProps) {
   const meta = materialization ? parseMetadata(materialization) : {};
   const planSources =
      buildPlan.status === "ready"
         ? Object.values(buildPlan.plan?.sources ?? {})
         : [];

   return (
      <Dialog
         open={materialization !== null}
         onClose={onClose}
         maxWidth="md"
         fullWidth
         aria-labelledby="materialization-detail-title"
      >
         {materialization && (
            <>
               <DialogTitle
                  sx={{ pr: 6, pb: 1.5 }}
                  id="materialization-detail-title"
               >
                  <Stack
                     direction="row"
                     alignItems="center"
                     spacing={1}
                     sx={{ mb: 0.75 }}
                  >
                     <Chip
                        size="small"
                        label={runLabel(materialization)}
                        color={runColor(materialization)}
                        variant={
                           isActiveStatus(materialization.status)
                              ? "filled"
                              : "outlined"
                        }
                     />
                     <TriggerLabel meta={meta} />
                  </Stack>
                  <Typography variant="subtitle1" sx={{ fontWeight: 600 }}>
                     {materialization.packageName ?? "Materialization"}
                  </Typography>
                  <Typography
                     variant="caption"
                     color="text.secondary"
                     sx={{
                        fontFamily: MONO_FONT_FAMILY,
                        wordBreak: "break-all",
                     }}
                  >
                     {materialization.id}
                  </Typography>
                  <IconButton
                     aria-label="close"
                     onClick={onClose}
                     sx={{ position: "absolute", right: 8, top: 8 }}
                  >
                     <CloseIcon fontSize="small" />
                  </IconButton>
               </DialogTitle>
               <DialogContent dividers>
                  <Box
                     sx={{
                        bgcolor: "action.hover",
                        borderRadius: 2,
                        p: 2,
                        mb: 3,
                        display: "grid",
                        gridTemplateColumns:
                           "repeat(auto-fit, minmax(140px, 1fr))",
                        gap: 2,
                     }}
                  >
                     <DetailField
                        label="Started"
                        value={formatTimestamp(
                           materialization.startedAt ??
                              materialization.createdAt,
                        )}
                     />
                     <DetailField
                        label="Completed"
                        value={formatTimestamp(materialization.completedAt)}
                     />
                     <DetailField
                        label="Duration"
                        value={formatDuration(
                           materialization.startedAt,
                           materialization.completedAt,
                        )}
                     />
                     <DetailField
                        label="Sources"
                        value={sourcesSummary(meta, " · ")}
                     />
                     <DetailField
                        label="Force refresh"
                        value={meta.forceRefresh ? "Yes" : "No"}
                     />
                  </Box>

                  {materialization.error && (
                     <Box
                        sx={{
                           borderRadius: 2,
                           p: 2,
                           mb: 3,
                           border: "1px solid",
                           borderColor: "error.main",
                        }}
                     >
                        <SectionLabel>
                           <Box component="span" sx={{ color: "error.main" }}>
                              Error
                           </Box>
                        </SectionLabel>
                        <Typography
                           variant="body2"
                           sx={{
                              fontFamily: MONO_FONT_FAMILY,
                              whiteSpace: "pre-wrap",
                           }}
                        >
                           {materialization.error}
                        </Typography>
                     </Box>
                  )}

                  <NotBuilt
                     title="Left-out files"
                     why="Nothing that these model files declare was built. Tables built before from the same text go on being used."
                     items={omittedFilesOf(materialization).map(
                        ({ file, retryable }) => ({
                           name: file,
                           message: retryable
                              ? "It reads a table or a connection that was away. Run it again once that is back."
                              : "It could not be used. The package's warnings say why.",
                        }),
                     )}
                  />
                  <NotBuilt
                     title="Failed sources"
                     why="Not built by this run."
                     items={failedSourcesOf(materialization)}
                  />
                  <NotBuilt
                     title="Refused sources"
                     why="Not built, because materializing them would be unsafe. They serve live until the model changes."
                     items={refusedSourcesOf(materialization)}
                  />

                  <Box sx={{ mb: 3 }}>
                     <SectionLabel>Build plan</SectionLabel>
                     {buildPlan.status === "loading" ? (
                        <Loading
                           text={LOADING_COPY.loading}
                           size={16}
                           centered={false}
                        />
                     ) : buildPlan.status === "unavailable" ? (
                        <Typography
                           variant="body2"
                           color="text.secondary"
                           sx={{ fontStyle: "italic" }}
                        >
                           The build plan is unavailable.
                        </Typography>
                     ) : planSources.length === 0 ? (
                        <Typography
                           variant="body2"
                           color="text.secondary"
                           sx={{ fontStyle: "italic" }}
                        >
                           This package has no materialized sources.
                        </Typography>
                     ) : (
                        <Table size="small">
                           <TableHead>
                              <TableRow>
                                 <TableCell>Source</TableCell>
                                 <TableCell>Connection</TableCell>
                                 <TableCell>Dialect</TableCell>
                                 <TableCell align="right">Columns</TableCell>
                                 <TableCell>Source Entity ID</TableCell>
                              </TableRow>
                           </TableHead>
                           <TableBody>
                              {planSources.map((source) => (
                                 <TableRow key={source.sourceID}>
                                    <TableCell
                                       sx={{ fontFamily: MONO_FONT_FAMILY }}
                                    >
                                       {source.name}
                                    </TableCell>
                                    <TableCell
                                       sx={{ fontFamily: MONO_FONT_FAMILY }}
                                    >
                                       {source.connectionName}
                                    </TableCell>
                                    <TableCell>
                                       {source.dialect ?? "-"}
                                    </TableCell>
                                    <TableCell align="right">
                                       {source.columns?.length ?? 0}
                                    </TableCell>
                                    <TableCell
                                       sx={{
                                          fontFamily: MONO_FONT_FAMILY,
                                          fontSize: "0.75rem",
                                          wordBreak: "break-all",
                                          maxWidth: 220,
                                       }}
                                    >
                                       {source.sourceEntityId}
                                    </TableCell>
                                 </TableRow>
                              ))}
                           </TableBody>
                        </Table>
                     )}
                  </Box>

                  <ManifestView
                     entries={materialization.manifest?.entries}
                     builtAt={materialization.manifest?.builtAt}
                  />
               </DialogContent>
            </>
         )}
      </Dialog>
   );
}

function DetailField({ label, value }: { label: string; value: string }) {
   return (
      <Box>
         <Typography variant="caption" color="text.secondary" display="block">
            {label}
         </Typography>
         <Typography variant="body2">{value}</Typography>
      </Box>
   );
}

/** One list of what a run did not build; nothing where `items` is empty. */
function NotBuilt({
   title,
   why,
   items,
}: {
   title: string;
   why: string;
   items: RunRefusal[];
}) {
   if (items.length === 0) return null;
   return (
      <Box
         sx={{
            borderRadius: 2,
            p: 2,
            mb: 3,
            border: "1px solid",
            borderColor: "warning.main",
         }}
      >
         <SectionLabel>
            <Box component="span" sx={{ color: "warning.main" }}>
               {title}
            </Box>
         </SectionLabel>
         <Typography variant="body2" color="text.secondary" sx={{ mb: 1 }}>
            {why}
         </Typography>
         {items.map(({ name, message }) => (
            <Box key={name} sx={{ mt: 1 }}>
               <Typography
                  variant="body2"
                  sx={{ fontFamily: MONO_FONT_FAMILY }}
               >
                  {name}
               </Typography>
               <Typography variant="body2" color="text.secondary">
                  {message}
               </Typography>
            </Box>
         ))}
      </Box>
   );
}
