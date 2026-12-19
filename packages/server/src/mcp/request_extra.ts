// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The part of the MCP request context the tools read: the HTTP headers, the client's abort, the JSON-RPC id its answer carries and the request's `_meta`. */
export interface RequestExtra {
   requestId?: string | number;
   /** Whether the SDK appends the modern protocol's result metadata. */
   modernResponse?: boolean;
   requestInfo?: { headers?: Record<string, string | string[] | undefined> };
   signal?: AbortSignal;
   /** The request's `_meta`, as the client sent it. */
   _meta?: Record<string, unknown>;
}
