// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import DeleteOutlineIcon from "@mui/icons-material/DeleteOutline";
import OpenInNewIcon from "@mui/icons-material/OpenInNew";
import {
   Alert,
   Box,
   Button,
   Container,
   IconButton,
   Stack,
   Tooltip,
   Typography,
} from "@mui/material";
import { useQueryClient } from "@tanstack/react-query";
import React, { useCallback, useEffect, useMemo, useState } from "react";
import {
   Database,
   type SkillSetSummary,
   type WorkflowSummary,
} from "../../client";
import { useNarrowScreen } from "../../hooks/useNarrowScreen";
import { useQueryWithApiError } from "../../hooks/useQueryWithApiError";
import { AddButton } from "../buttons";
import { PackageProblems } from "./PackageProblems";
import { PackageTests } from "./PackageTests";
import { ApiErrorDisplay } from "../ApiErrorDisplay";
import { Loading } from "../Loading";
import { chooseWorkspace } from "../ReportBuilder/documentSession";
import { createRoute, type CreateTarget } from "../DocumentCreate";
import type {
   DocumentLocator,
   Workspace,
} from "../DocumentStorage/DocumentStorage";
import { useOptionalDocumentStorage } from "../DocumentStorage/DocumentStorageProvider";
import { Report } from "../Report";
import { useServer } from "../ServerProvider";
import { NewDocumentDialog } from "./NewDocumentDialog";
import type { ReportEventHandler } from "../Report/telemetry";
import { DataSchemaDialog, formatRowCount } from "./DataSchemaDialog";
import { encodeResourceUri, parseResourceUri } from "../../utils/formatting";
import { serverBaseUrl } from "../../utils/dataAppEmbed";
import ContentTypeIcon, {
   CONTENT_TINT,
   type ContentType,
} from "./ContentTypeIcon";
import { ItemRow } from "../ItemRow";
import {
   isHidden,
   OffSurfacePill,
   PublicSurfacePill,
   surfaceRowLabel,
   type FileSurface,
} from "../ModelViewer/offSurface";
import { Materializations } from "../Materializations";
import { PackageSection } from "../PackageSection";
import { draftKey } from "../DocumentCreate/documentPath";
import {
   documentSlug,
   listedLayout,
   reportEditRoute,
   reportRoute,
   type ListedReport,
   type ReportLayout,
} from "./documentLocation";
import { invalidateReportQueries } from "./reportQueries";
import { useReportListing } from "./useDocumentLocation";
import { usePackageVersions } from "./usePackageVersions";
import { VersionSwitch } from "./VersionSwitch";

/**
 * The pinned README: a report at the package root whose basename is README,
 * in any case. The legacy root `README.malloynb` wins when both exist, so a
 * listing order never flips the pin.
 */
const README_NOTEBOOK = "README.malloynb";
const isRootReadme = (path: string | undefined) =>
   !!path &&
   !path.includes("/") &&
   documentSlug(path)?.toLowerCase() === "readme";

/** An older Publisher with no route lists none; any other failure is the caller's to show. */
const noneOn404 = async <T extends { data: unknown[] }>(
   read: () => Promise<T>,
): Promise<T> => {
   try {
      return await read();
   } catch (e) {
      if ((e as { response?: { status?: number } })?.response?.status === 404) {
         return { data: [] } as unknown as T;
      }
      throw e;
   }
};

/** A failed listing the page says so for; a 409 is the server's `skill-sets-not-served` note, which the package's notes already carry. */
const unreadable = (query: {
   isError: boolean;
   error: { status?: number } | null;
}) => query.isError && query.error?.status !== 409;

/** A report the package page asks its host to open, and how. */
export interface OpenDocumentRequest {
   /** The report's package path, `sales/q3.malloy`: its identity, and how to open it. */
   path: string;
   layout: ReportLayout;
   /** @deprecated The basename, a label only: two reports may share it. Open by `path`. */
   slug: string;
   /** `edit` for a document just created or a draft picked up; `view` otherwise. */
   mode: "view" | "edit";
}

/** A model file the package page asks its host to open. */
export interface OpenModelRequest {
   /** The file's package path, `orders.malloy`. */
   path: string;
   /**
    * The package's `index.malloy` hides this file. Listed only with
    * `includeHiddenFilesAndSources`, so the host opens it where it reads
    * hidden files.
    */
   isHidden: boolean;
}

interface PackageProps {
   onClickPackageFile?: (to: string, event?: React.MouseEvent) => void;
   /**
    * List the model files the package's `index.malloy` hides too, each marked
    * Private, with the root `index.malloy` marked Public. For a reader the
    * host lets read the package's hidden files: the server lists them to
    * anyone who asks, so the host decides who asks.
    */
   includeHiddenFilesAndSources?: boolean;
   /**
    * Open a model file. Absent, the page navigates to `/<env>/<pkg>/<path>`,
    * which for a hidden file is a page that cannot read it, so a host that
    * passes `includeHiddenFilesAndSources` routes this too.
    */
   onOpenModel?: (request: OpenModelRequest, event?: React.MouseEvent) => void;
   /**
    * Open a report, to read or to edit. Where reading and editing live is the
    * host's business, not the package page's, so a host with a builder of its
    * own routes this. Absent, the page navigates to the Console's own routes:
    * the report's path, and the same path with `?edit` to edit.
    */
   onOpenDocument?: (
      request: OpenDocumentRequest,
      event?: React.MouseEvent,
   ) => void;
   resourceUri: string;
   /** What the New report dialog creates, or why it could not; see `ReportEvent`. */
   onEvent?: ReportEventHandler;
   /**
    * Open another version of the package, picked from the title's version
    * switch. Absent, the page navigates to the Console's own route for it,
    * `/<env>/<pkg>/<version>`. Only a package with published versions shows
    * the switch.
    */
   onSelectVersion?: (versionId: string, event?: React.MouseEvent) => void;
   /**
    * Show another version in place of the one on screen after it was
    * archived or deleted: a version's id, or undefined for `latest`. Meant to
    * replace the address rather than add to history. Absent, the version is
    * opened with `onSelectVersion`.
    */
   onReplaceVersion?: (versionId: string | undefined) => void;
}

export default function Package({
   onClickPackageFile,
   includeHiddenFilesAndSources = false,
   onOpenModel,
   onOpenDocument,
   resourceUri,
   onEvent,
   onSelectVersion,
   onReplaceVersion,
}: PackageProps) {
   const { apiClients, server, mutable } = useServer();
   const queryClient = useQueryClient();
   const onClick =
      onClickPackageFile ??
      ((to: string) => {
         window.location.href = to;
      });
   const { environmentName, packageName, versionId } =
      parseResourceUri(resourceUri);
   // A package with published versions is immutable: it shows which version
   // is on screen, and offers nothing that writes into the package. Until
   // its listing has said it has none, nothing that writes is offered either:
   // while the listing loads, or when it failed.
   const versionListing = usePackageVersions(environmentName, packageName);
   const { versions } = versionListing;
   const versioned = versions.length > 0;
   const editable =
      !versioned && !versionListing.isPending && !versionListing.isError;
   const selectVersion =
      onSelectVersion ??
      ((id: string, event?: React.MouseEvent) =>
         onClick(
            `/${encodeURIComponent(environmentName)}/${encodeURIComponent(packageName)}/${encodeURIComponent(id)}`,
            event,
         ));
   const openDocument =
      onOpenDocument ??
      ((request: OpenDocumentRequest, event?: React.MouseEvent) => {
         const to =
            request.mode === "edit"
               ? reportEditRoute(environmentName, packageName, request.path)
               : reportRoute(environmentName, packageName, request.path);
         // Without an event, called exactly as before this hook existed.
         if (event) onClick(to, event);
         else onClick(to);
      });

   const [schemaDatabase, setSchemaDatabase] = useState<Database | null>(null);
   const [creating, setCreating] = useState(false);
   const narrow = useNarrowScreen();

   // Every report the host keeps for this package in a writeable workspace: the
   // builder's drafts, both of reports the package does not have yet and of
   // reports it does, listed so they are found rather than stumbled on.
   // Each carries the workspace's own description, because where a document is
   // kept is the backend's to say and only one host's answer is "this browser".
   const storage = useOptionalDocumentStorage()?.documentStorage;
   const [drafts, setDrafts] = useState<
      { locator: DocumentLocator; where: string }[]
   >([]);
   // Where a create may land is the chosen workspace's to say, so New waits
   // for the answer; a host whose workspaces cannot be listed gets no New
   // rather than a guess that could write the package under its record.
   const [workspace, setWorkspace] = useState<
      { state: "pending" | "failed" } | { state: "ready"; chosen?: Workspace }
   >({ state: storage ? "pending" : "ready" });
   const refreshDrafts = useCallback(async () => {
      if (!storage) return;
      let workspaces: Workspace[];
      try {
         workspaces = await storage.listWorkspaces(false);
      } catch {
         setWorkspace({ state: "failed" });
         return;
      }
      setWorkspace({ state: "ready", chosen: chooseWorkspace(workspaces) });
      const found: { locator: DocumentLocator; where: string }[] = [];
      // One listing per workspace, every layout: a draft is found by its path under this package.
      const prefix = draftKey(environmentName, packageName, "");
      for (const candidate of workspaces.filter((w) => w.writeable))
         for (const locator of await storage.listDocuments(candidate))
            if (locator.path.startsWith(prefix))
               found.push({ locator, where: candidate.description });
      setDrafts(found);
   }, [storage, environmentName, packageName]);
   useEffect(() => {
      void refreshDrafts();
   }, [refreshDrafts]);
   const draftPath = (locator: DocumentLocator) =>
      locator.path.slice(draftKey(environmentName, packageName, "").length);

   const pkgQuery = useQueryWithApiError({
      queryKey: ["package", environmentName, packageName, versionId],
      queryFn: () =>
         apiClients.packages.getPackage(
            environmentName,
            packageName,
            versionId,
            false,
         ),
   });

   // The package's skill sets and its workflows, each from its own route.
   const skillSetsQuery = useQueryWithApiError({
      queryKey: ["package-skill-sets", environmentName, packageName, versionId],
      queryFn: () =>
         noneOn404(() =>
            apiClients.skillSets.listSkillSets(
               environmentName,
               packageName,
               versionId,
            ),
         ),
   });
   const workflowsQuery = useQueryWithApiError({
      queryKey: ["package-workflows", environmentName, packageName, versionId],
      queryFn: () =>
         noneOn404(() =>
            apiClients.workflows.listWorkflows(
               environmentName,
               packageName,
               versionId,
            ),
         ),
   });

   // One listing for both layouts, by path, shared with every other reader.
   const reportListing = useReportListing(
      environmentName,
      packageName,
      versionId,
   );

   // The hidden files' listing is its own entry, so a reader's surface-only
   // listing is never shown in its place or it in theirs.
   const modelsQuery = useQueryWithApiError({
      queryKey: [
         "models",
         environmentName,
         packageName,
         versionId,
         ...(includeHiddenFilesAndSources ? ["off-surface"] : []),
      ],
      queryFn: () =>
         apiClients.models.listModels(
            environmentName,
            packageName,
            versionId,
            includeHiddenFilesAndSources || undefined,
         ),
   });

   const databasesQuery = useQueryWithApiError({
      queryKey: ["databases", environmentName, packageName, versionId],
      queryFn: () =>
         apiClients.databases.listDatabases(
            environmentName,
            packageName,
            versionId,
         ),
   });

   // List of in-package HTML data apps bundled inside the package.
   // Goes through the configured API client so consumers using a non-default
   // baseURL or Bearer auth (via <ServerProvider>) get the same plumbing as
   // every other endpoint.
   // A published version lists its own data apps, each `resource` naming that
   // version, so the key carries it, the same key DataAppViewer reads.
   const dataAppsQuery = useQueryWithApiError({
      queryKey: ["data-apps", environmentName, packageName, versionId],
      queryFn: async () => {
         try {
            return await apiClients.dataApps.listDataApps(
               environmentName,
               packageName,
               versionId,
            );
         } catch (e) {
            // A 404 or transport-level failure (older Publisher without the
            // /data-apps route, network blip) is non-fatal: render the package
            // page without an Apps section. A genuinely missing package
            // surfaces its own error via the package query above, so an empty
            // list here can't hide it.
            const status = (e as { response?: { status?: number } })?.response
               ?.status;
            if (status === 404 || status === undefined) {
               return { data: [] } as Awaited<
                  ReturnType<typeof apiClients.dataApps.listDataApps>
               >;
            }
            throw e;
         }
      },
   });
   const dataApps = dataAppsQuery.data?.data ?? [];

   const reports: ListedReport[] = reportListing.reports.filter(
      (r) => !!r.path,
   );
   const artifacts = reportRows(reports);
   // A report is listed once, under Reports. Its file is a model like any
   // other, so it would otherwise appear a second time under Models
   // where clicking it opens the Explorer rather than the report. The listed
   // paths decide it, never a directory name.
   const reportPaths = new Set(
      reports
         .map((report) => report.path)
         .filter((path): path is string => path !== undefined),
   );
   const models = (modelsQuery.data?.data ?? [])
      .slice()
      .filter((model) => !reportPaths.has(model.path))
      .sort((a, b) => a.path.localeCompare(b.path));
   // Where the hidden files are listed, the published root `index.malloy`
   // leads them: it is the file a reader opens first.
   if (includeHiddenFilesAndSources) {
      const root = models.findIndex((model) => model.path === "index.malloy");
      if (root > 0) models.unshift(...models.splice(root, 1));
   }
   // Marked only where hidden files are listed: the root `index.malloy` is
   // what the package publishes, and a file it hides is Private.
   const surfaceOf = (model: {
      path?: string;
      isHidden?: boolean;
   }): FileSurface | undefined => {
      if (!includeHiddenFilesAndSources) return undefined;
      if (isHidden(model)) return "private";
      return model.path === "index.malloy" ? "public" : undefined;
   };
   const openModel =
      onOpenModel ??
      ((request: OpenModelRequest, event?: React.MouseEvent) =>
         onClick(`/${environmentName}/${packageName}/${request.path}`, event));
   const databases = (databasesQuery.data?.data ?? [])
      .slice()
      .sort((a, b) => a.path.localeCompare(b.path));

   // A non-authoritative browser workspace is never a create target: a
   // document made there would look saved and exist for one reader only.
   const route =
      workspace.state === "ready"
         ? createRoute({
              authoritative: workspace.chosen?.authoritative === true,
              mutable: mutable && editable,
              canStore: workspace.chosen?.writeable === true,
              ...(versionId === undefined ? {} : { versionId }),
           })
         : undefined;
   // A name is chosen against the listings, so New waits for both rather than offering names a still-loading listing would have taken.
   const listingsSettled =
      reportListing.settled && (modelsQuery.isSuccess || modelsQuery.isError);
   const canCreate = route !== undefined && listingsSettled;
   // The editors step aside on a narrow screen, so no entry point to one is offered there.
   const canNew = canCreate && !narrow;
   const createTarget = useMemo((): CreateTarget | undefined => {
      if (!canCreate) return undefined;
      const existing = [
         ...reportListing.reports.flatMap((r) => (r.path ? [r.path] : [])),
         ...(modelsQuery.data?.data ?? []).flatMap((m) =>
            m.path ? [m.path] : [],
         ),
      ];
      if (route === "storage" && storage && workspace.state === "ready") {
         if (!workspace.chosen) return undefined;
         return {
            route,
            storage,
            workspace: workspace.chosen,
            environmentName,
            packageName,
            existing,
         };
      }
      if (route !== "package") return undefined;
      return {
         route,
         existing,
         write: async (path, source) => {
            await apiClients.models.updateModelSource(
               environmentName,
               packageName,
               path,
               { source },
            );
         },
      };
   }, [
      canCreate,
      route,
      storage,
      workspace,
      environmentName,
      packageName,
      apiClients,
      reportListing.reports,
      modelsQuery.data,
   ]);

   const description = pkgQuery.data?.data?.description ?? "";
   const workflows = workflowsQuery.data?.data ?? [];
   const skillSets = defaultFirst(skillSetsQuery.data?.data ?? []);
   const readmePath = (
      reports.find((r) => r.path === README_NOTEBOOK) ??
      reports.find((r) => isRootReadme(r.path))
   )?.path;

   // The models list is FILTERED by the report listing, so every section waits
   // for it: gated on anything less, a late listing would show a report under
   // Models and then take it away. A failure cannot hang the page, since the
   // query turns a 404 or a transport failure into an empty list; the cost is
   // one parallel request's latency.
   const isLoading = !reportListing.settled;

   const versionSwitch = versioned ? (
      <VersionSwitch
         environmentName={environmentName}
         packageName={packageName}
         versions={versions}
         {...(versionId !== undefined ? { selectedVersionId: versionId } : {})}
         onSelectVersion={selectVersion}
         {...(onReplaceVersion ? { onReplaceVersion } : {})}
         // Deleting the only version deletes the package: back to its
         // environment.
         onPackageDeleted={() =>
            onClick(`/${encodeURIComponent(environmentName)}`)
         }
         canManage={mutable}
      />
   ) : null;

   const title = (
      <Stack direction="row" alignItems="center" spacing={1.5} sx={{ mb: 0.5 }}>
         <Typography
            variant="h4"
            component="h1"
            sx={{ fontWeight: 600, letterSpacing: "-0.025em" }}
         >
            {packageName}
         </Typography>
         {versionSwitch}
      </Stack>
   );

   // A failed refetch keeps the package already on screen.
   if (pkgQuery.isLoadingError) {
      const error = (
         <ApiErrorDisplay
            error={pkgQuery.error}
            context={`${environmentName} > ${packageName}`}
         />
      );
      // A version that cannot be served (archived, unknown, or no `latest`
      // yet) still offers the switch, the way to one that can.
      return versionSwitch ? (
         <Container
            maxWidth={false}
            sx={{ maxWidth: 1024, mx: "auto", px: 3, py: 6 }}
         >
            <Box sx={{ mb: 4 }}>{title}</Box>
            {error}
         </Container>
      ) : (
         error
      );
   }

   return (
      <Container
         maxWidth={false}
         sx={{ maxWidth: 1024, mx: "auto", px: 3, py: 6 }}
      >
         <Box sx={{ mb: 4 }}>
            {title}
            {description && (
               <Typography variant="body2" color="text.secondary">
                  {description}
               </Typography>
            )}
         </Box>

         <PackageProblems warnings={pkgQuery.data?.data?.warnings} />

         <PackageTests
            resourceUri={resourceUri}
            hasTestWarnings={(pkgQuery.data?.data?.warnings ?? []).some((w) =>
               (w.code ?? "").startsWith("test-"),
            )}
         />

         {versionListing.isError && (
            <Box sx={{ mb: 4 }}>
               <Alert
                  severity="warning"
                  action={
                     <Button
                        color="inherit"
                        size="small"
                        onClick={versionListing.refetch}
                     >
                        Retry
                     </Button>
                  }
               >
                  Could not read this package&apos;s versions, so nothing that
                  changes it is offered until they load.
               </Alert>
            </Box>
         )}

         {isLoading && <Loading text="Loading package..." />}

         {createTarget && (
            <NewDocumentDialog
               open={creating}
               layout="linear"
               environmentName={environmentName}
               packageName={packageName}
               {...(versionId !== undefined ? { versionId } : {})}
               // A report is built on what the package publishes.
               models={models
                  .filter((model) => !isHidden(model))
                  .map((model) => model.path)
                  .filter(
                     (path): path is string =>
                        typeof path === "string" &&
                        path.endsWith(".malloy") &&
                        !reportPaths.has(path),
                  )}
               modelsLoading={modelsQuery.isPending}
               {...(modelsQuery.isLoadingError
                  ? { modelsError: modelsQuery.error }
                  : {})}
               onRetryModels={() => void modelsQuery.refetch()}
               target={createTarget}
               {...(onEvent ? { onEvent } : {})}
               onClose={() => setCreating(false)}
               onCreated={(created) => {
                  setCreating(false);
                  invalidateReportQueries(queryClient);
                  void queryClient.invalidateQueries({ queryKey: ["models"] });
                  openDocument({
                     path: created.path,
                     layout: created.layout,
                     slug: created.slug,
                     mode: "edit",
                  });
               }}
            />
         )}

         {!isLoading && (
            <>
               {/* A listing that never loaded renders identically to a package with
                   none: the list falls back to `[]` and the section hides
                   itself. Only `pkgQuery` reaches the error page, so nothing
                   else here would say a word, and one failed list hides only
                   half the artifacts. The 404 swallowed in each query is an
                   older Publisher with no route, which genuinely has none. */}
               {reportListing.isLoadingError && (
                  <Box sx={{ mb: 4 }}>
                     <Alert
                        severity="warning"
                        action={
                           <Button
                              color="inherit"
                              size="small"
                              onClick={() => void reportListing.refetch()}
                           >
                              Retry
                           </Button>
                        }
                     >
                        Could not list this package&apos;s reports, so any it
                        has are missing from this page.
                     </Alert>
                  </Box>
               )}
               {/* The Skill sets and Workflows sections hide when empty, so a
                   failed read would look like a package that declares none. */}
               {(unreadable(skillSetsQuery) || unreadable(workflowsQuery)) && (
                  <Box sx={{ mb: 4 }}>
                     <Alert
                        severity="warning"
                        action={
                           <Button
                              color="inherit"
                              size="small"
                              onClick={() => {
                                 if (unreadable(skillSetsQuery)) {
                                    void skillSetsQuery.refetch();
                                 }
                                 if (unreadable(workflowsQuery)) {
                                    void workflowsQuery.refetch();
                                 }
                              }}
                           >
                              Retry
                           </Button>
                        }
                     >
                        Could not read this package&apos;s{" "}
                        {[
                           unreadable(skillSetsQuery) && "skill sets",
                           unreadable(workflowsQuery) && "workflows",
                        ]
                           .filter(Boolean)
                           .join(" and ")}
                        , so any it has are missing from this page.
                     </Alert>
                  </Box>
               )}
               {(artifacts.length > 0 || canCreate) && (
                  <PackageSection
                     title="Reports"
                     count={artifacts.length}
                     {...(canNew
                        ? {
                             // The section heading's add button, as every
                             // other section's: "+ Report".
                             action: (
                                <AddButton
                                   label="Report"
                                   onClick={() => setCreating(true)}
                                />
                             ),
                          }
                        : {})}
                  >
                     {artifacts.length === 0 && (
                        <EmptyRow
                           label="No reports yet"
                           {...(canNew
                              ? {
                                   action: {
                                      label: "Add report",
                                      onClick: () => setCreating(true),
                                   },
                                }
                              : {})}
                        />
                     )}
                     {artifacts.map((artifact) => (
                        <PackageItemRow
                           key={artifact.path}
                           type={
                              artifact.layout === "grid"
                                 ? "dashboard"
                                 : "report"
                           }
                           label={artifact.label}
                           rightLabel={artifact.layout}
                           {...(artifact.secondary === undefined
                              ? {}
                              : { description: artifact.secondary })}
                           onClick={(event) =>
                              artifact.path.endsWith(".malloynb")
                                 ? onClick(
                                      `/${environmentName}/${packageName}/${artifact.path}`,
                                      event,
                                   )
                                 : openDocument(
                                      {
                                         path: artifact.path,
                                         layout: artifact.layout,
                                         slug: artifact.slug,
                                         mode: "view",
                                      },
                                      event,
                                   )
                           }
                        />
                     ))}
                  </PackageSection>
               )}
               {/* A draft opens in the builder, which saves into the
                   package: not offered where nothing may be written. */}
               {editable && drafts.length > 0 && (
                  <PackageSection title="Drafts" count={drafts.length}>
                     {drafts.map(({ locator, where }) => (
                        <PackageItemRow
                           key={`${locator.workspace}:${locator.path}`}
                           type={
                              locator.type === "grid" ? "dashboard" : "report"
                           }
                           label={draftPath(locator)}
                           rightLabel={where}
                           onClick={(event) =>
                              openDocument(
                                 {
                                    path: draftPath(locator),
                                    layout: locator.type,
                                    slug:
                                       documentSlug(draftPath(locator)) ?? "",
                                    mode: "edit",
                                 },
                                 event,
                              )
                           }
                           trailingAction={
                              <Tooltip title="Delete this draft">
                                 <IconButton
                                    size="small"
                                    aria-label={`Delete draft ${draftPath(locator)}`}
                                    onClick={(event) => {
                                       event.stopPropagation();
                                       void storage
                                          ?.deleteDocument(locator)
                                          .then(refreshDrafts);
                                    }}
                                 >
                                    <DeleteOutlineIcon fontSize="small" />
                                 </IconButton>
                              </Tooltip>
                           }
                        />
                     ))}
                  </PackageSection>
               )}

               {dataApps.length > 0 && (
                  <PackageSection title="Apps" count={dataApps.length}>
                     {dataApps.map((dataApp) => {
                        const hasTitle =
                           !!dataApp.title && dataApp.title !== dataApp.path;
                        // Standalone (raw) URL: the Publisher static-file route.
                        // dataApp.resource is the root-relative path; we join it
                        // with the data origin (the API base minus /api/v0),
                        // which may differ from the SPA origin when the SDK is
                        // embedded in a host app on another domain.
                        const standaloneUrl = `${serverBaseUrl(server)}${
                           dataApp.resource
                        }`;
                        return (
                           <PackageItemRow
                              key={dataApp.path}
                              type="dataApp"
                              label={hasTitle ? dataApp.title : dataApp.path}
                              rightLabel={hasTitle ? dataApp.path : undefined}
                              onClick={(event) => {
                                 if (onClickPackageFile) {
                                    // Host app routes within SPA to an embedded
                                    // <DataAppViewer> that iframes the standalone
                                    // URL. The `data-apps/` prefix lets the
                                    // router branch off the existing model-path
                                    // catch-all.
                                    onClickPackageFile(
                                       `/${environmentName}/${packageName}/data-apps/${dataApp.path}`,
                                       event,
                                    );
                                 } else {
                                    // No host app: navigate to standalone HTML.
                                    if (
                                       event &&
                                       (event.metaKey || event.ctrlKey)
                                    ) {
                                       window.open(standaloneUrl, "_blank");
                                    } else {
                                       window.location.href = standaloneUrl;
                                    }
                                 }
                              }}
                              trailingAction={
                                 <Tooltip title="Open standalone in new tab">
                                    <IconButton
                                       size="small"
                                       href={standaloneUrl}
                                       target="_blank"
                                       rel="noopener noreferrer"
                                       aria-label="Open standalone in new tab"
                                       onClick={(event) =>
                                          event.stopPropagation()
                                       }
                                       sx={{ color: "text.secondary" }}
                                    >
                                       <OpenInNewIcon fontSize="small" />
                                    </IconButton>
                                 </Tooltip>
                              }
                           />
                        );
                     })}
                  </PackageSection>
               )}

               <PackageSection title="Models" count={models.length}>
                  {models.map((model) => {
                     const surface = surfaceOf(model);
                     return (
                        <PackageItemRow
                           key={model.path}
                           type="model"
                           label={model.path}
                           onClick={(event) =>
                              openModel(
                                 {
                                    path: model.path,
                                    isHidden: isHidden(model),
                                 },
                                 event,
                              )
                           }
                           {...(surface === undefined
                              ? {}
                              : {
                                   // The pill is not a tab stop; its why is in the row's name.
                                   ariaLabel: `${model.path}${surfaceRowLabel(surface)}`,
                                   trailingAction:
                                      surface === "private" ? (
                                         <OffSurfacePill />
                                      ) : (
                                         <PublicSurfacePill />
                                      ),
                                })}
                        />
                     );
                  })}
                  {models.length === 0 && <EmptyRow label="No models" />}
               </PackageSection>

               {skillSets.length > 0 && (
                  <PackageSection
                     title="Skill sets"
                     count={skillSets.length}
                     description="Folders of skills, declared in publisher.json. The default set's skills are offered to every session; a chat or a workflow picks the others."
                  >
                     {skillSets.map((set) => (
                        <PackageItemRow
                           key={set.name}
                           type="skillSet"
                           label={set.name}
                           {...(set.description
                              ? { description: set.description }
                              : {})}
                           {...(set.name === DEFAULT_SKILL_SET
                              ? { rightLabel: "Always on" }
                              : {})}
                        />
                     ))}
                  </PackageSection>
               )}

               {workflows.length > 0 && (
                  <PackageSection
                     title="Workflows"
                     count={workflows.length}
                     description="Declared in publisher.json. Name one in an agent session to run it with the skill sets it lists."
                  >
                     {workflows.map((workflow) => (
                        <PackageWorkflowRow
                           key={workflow.name}
                           workflow={workflow}
                        />
                     ))}
                  </PackageSection>
               )}

               <PackageSection title="Data" count={databases.length}>
                  {databases.map((database) => (
                     <PackageItemRow
                        key={database.path}
                        type="data"
                        label={database.path}
                        rightLabel={
                           // A file the server could not probe is listed with
                           // `error` and no `info`; show that instead of a
                           // row count rather than reading through undefined.
                           // A count withheld beside a gated source (rule K-1)
                           // shows nothing.
                           database.info
                              ? database.info.rowCount === undefined
                                 ? ""
                                 : formatRowCount(database.info.rowCount)
                              : "Unreadable"
                        }
                        onClick={() => setSchemaDatabase(database)}
                     />
                  ))}
                  {databases.length === 0 && <EmptyRow label="No data files" />}
               </PackageSection>

               <Materializations
                  resourceUri={resourceUri}
                  versioned={!editable}
               />

               {readmePath && (
                  <Box sx={{ mt: 6 }}>
                     <Report
                        resourceUri={encodeResourceUri({
                           environmentName,
                           packageName,
                           versionId,
                        })}
                        path={readmePath}
                        onLinkNavigate={onClick}
                     />
                  </Box>
               )}
            </>
         )}

         <DataSchemaDialog
            database={schemaDatabase}
            onClose={() => setSchemaDatabase(null)}
         />
      </Container>
   );
}

function PackageItemRow({
   type,
   label,
   description,
   rightLabel,
   onClick,
   trailingAction,
   ariaLabel,
}: {
   type: ContentType;
   label: string;
   ariaLabel?: string;
   description?: string;
   rightLabel?: string;
   onClick?: (event: React.MouseEvent) => void;
   /** Optional element rendered at the end of the row (e.g. an
    *  "open in new tab" icon button). Clicks on it should
    *  `event.stopPropagation()` so the row click doesn't also fire. */
   trailingAction?: React.ReactNode;
}) {
   return (
      <ItemRow
         icon={<ContentTypeIcon type={type} />}
         tint={CONTENT_TINT[type]}
         label={label}
         mono
         {...(description === undefined ? {} : { description })}
         {...(rightLabel === undefined ? {} : { rightLabel })}
         {...(onClick === undefined ? {} : { onClick })}
         {...(trailingAction === undefined ? {} : { trailingAction })}
         {...(ariaLabel === undefined ? {} : { ariaLabel })}
      />
   );
}

/** The skill set whose skills every agent session is offered. */
const DEFAULT_SKILL_SET = "default";

/** The listing is in name order; the always-on set leads it. */
function defaultFirst(sets: SkillSetSummary[]): SkillSetSummary[] {
   return [
      ...sets.filter((set) => set.name === DEFAULT_SKILL_SET),
      ...sets.filter((set) => set.name !== DEFAULT_SKILL_SET),
   ];
}

function PackageWorkflowRow({ workflow }: { workflow: WorkflowSummary }) {
   return (
      <>
         <PackageItemRow
            type="workflow"
            label={workflow.name}
            {...(workflow.description
               ? { description: workflow.description }
               : {})}
         />
         {workflow.skillSetNames.length > 0 && (
            <Typography
               variant="caption"
               color="text.secondary"
               sx={{ display: "block", ml: 6, mb: 0.5 }}
            >
               Skill sets: {workflow.skillSetNames.join(", ")}
            </Typography>
         )}
      </>
   );
}

interface ReportRow {
   path: string;
   layout: ReportLayout;
   /** The basename, a label. */
   slug: string;
   label: string;
   /** The path, when the label alone does not say which file this is. */
   secondary: string | undefined;
}

/** Every report as one list: the title when set, else the basename, ordered by what is shown. */
function reportRows(reports: readonly ListedReport[]): ReportRow[] {
   const rows = reports.map((r) => ({
      path: r.path ?? "",
      layout: listedLayout(r),
      slug: documentSlug(r.path) ?? r.path ?? "",
      title: r.title,
   }));
   const slugCount = new Map<string, number>();
   for (const row of rows)
      slugCount.set(row.slug, (slugCount.get(row.slug) ?? 0) + 1);
   return rows
      .map(({ title, ...row }): ReportRow => {
         // A title equal to the basename or path is the server's fallback for a file that names itself neither way.
         const hasTitle = !!title && title !== row.slug && title !== row.path;
         // The path is shown whenever the label alone does not name the file: a title, a basename two reports share, or a report below the root.
         const ambiguous = (slugCount.get(row.slug) ?? 0) > 1;
         // A legacy `.malloynb` with no title of its own is named by its file, extension included.
         const label = hasTitle
            ? title
            : row.path.endsWith(".malloynb")
              ? row.path
              : row.slug;
         return {
            ...row,
            label,
            secondary:
               label !== row.path &&
               (hasTitle || ambiguous || row.path.includes("/"))
                  ? row.path
                  : undefined,
         };
      })
      .sort(
         (a, b) =>
            a.label.localeCompare(b.label) || a.path.localeCompare(b.path),
      );
}

function EmptyRow({
   label,
   action,
}: {
   label: string;
   action?: {
      label: string;
      onClick: (event: React.MouseEvent<HTMLElement>) => void;
   };
}) {
   return (
      <Stack direction="row" sx={{ alignItems: "center", gap: 1, py: 1 }}>
         <Typography
            variant="body2"
            color="text.secondary"
            sx={{ fontStyle: "italic" }}
         >
            {label}
         </Typography>
         {action && (
            <Button size="small" onClick={action.onClick}>
               {action.label}
            </Button>
         )}
      </Stack>
   );
}
