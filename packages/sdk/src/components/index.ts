// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Exported because Report and DashboardTile both present request failures
// through it; a host composing those needs the same presentation for its own.
export { ApiErrorDisplay, type ApiErrorDisplayProps } from "./ApiErrorDisplay";
// The Console's button roles; see `buttons.tsx`. Exported so a host — the
// Publisher app included — builds its own screens out of the same four.
export { AddButton, SecondaryButton } from "./buttons";
export { AppDialog } from "./AppDialog";
export { UnsavedChangesDialog } from "./UnsavedChangesDialog";
export { BackLink } from "./BackLink";
export { NarrowEditGate } from "./NarrowEditGate";
// For a host that holds a report as text and resolves its own givens.
export { localGivenSpec } from "./ReportBuilder/localGiven";
export { malloyLiteral } from "../utils/malloyLiteral";
export {
   clearReportDraft,
   draftStorageAvailable,
   reportDraftKey,
   type ReportDraftTarget,
} from "./ReportBuilder/useReportDraft";
// The Console's palette, and the two maps drawn from it. Exported so a host
// paints its own chrome — the Publisher app's theme included — from the same
// hues rather than picking a near-miss beside them.
export { MONO_FONT_FAMILY, PALETTE, SURFACE_TINT } from "./styles";
export { useRouterClickHandler, type NavigationClick } from "./click_helper";
export * from "./Dashboard";
export * from "./DataAppViewer";
export * from "./drill";
export * from "./Environment";
export * from "./filter";
export * from "./given";
export * from "./Home";
export * from "./Loading";
export * from "./Materializations";
export * from "./Model";
export * from "./ModelCode";
export * from "./ModelViewer";
export * from "./Package";
export {
   Prose,
   type ProseLinkContext,
   type ProseProps,
   type ProseVariant,
} from "./Prose";
export * from "./QueryResult";
export * from "./RenderedResult";
export * from "./Report";
export * from "./legacy";
export { ServerProvider, useServer } from "./ServerProvider";
export type {
   ModelPage,
   ServerContextValue,
   ServerProviderProps,
} from "./ServerProvider";
export * from "./DocumentStorage";
