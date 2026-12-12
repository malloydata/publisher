// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

export * from "./components";
export { default as ConnectionExplorer } from "./components/Environment/ConnectionExplorer";
export { useServer } from "./components/ServerProvider";
export * from "./hooks";
export { useRawQueryData } from "./hooks/useRawQueryData";
export * from "./theme";
// The Console's write events, and the seam a host installs a sink into. Set
// once at boot: the dialogs that write are not mounted by the host, so there
// is nothing to hand a handler to.
export {
   setConsoleEventHandler,
   type ConsoleEvent,
   type ConsoleEventHandler,
   type ConsoleResource,
} from "./telemetry/consoleEvents";
export * from "./utils/formatting";
// How a package's own files are addressed. Exported because a host that renders
// its own "this path is not a model" state has to point at the URL that does
// serve the file, and this is the one place that string is built.
export {
   packageFileUrl,
   PUBLISHER_COLOR_SCHEME_APPLIED_MESSAGE_TYPE,
   PUBLISHER_COLOR_SCHEME_MESSAGE_TYPE,
   PUBLISHER_COLOR_SCHEME_REQUEST_MESSAGE_TYPE,
   type PublisherColorScheme,
} from "./utils/dataAppEmbed";
// The host side of the data-app event bus, for hosts that own their iframe.
export {
   createDataAppBridge,
   createDataAppNonce,
   PublisherBridgeError,
   type DataAppBridge,
   type DataAppBridgeOptions,
   type HandlesPayload,
   type PublisherEnvelope,
   type PublisherErrorCode,
   type PublisherEventType,
   type PublisherGivensPayload,
   type PublisherHandler,
   type PublisherMessageMeta,
   type PublisherPayload,
   type PublisherPayloads,
   type PublisherQueryRan,
   type PublisherReply,
   type PublisherReplyPayload,
   type PublisherReplyPayloads,
   withDataAppNonce,
} from "./utils/dataAppBridge";
export * from "./constants/docLinks";
