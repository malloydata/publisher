// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// k6-side helpers for the fleet scenarios (`tenants`, `scale`, `churn`):
// the fleet file the runner writes, a request per operation tagged with its
// `op`, and deterministic picking. Unlike lib/k6.ts every request names its
// own environment, because a fleet spans many.
//
// This file runs inside k6 (goja), not Bun: only k6 modules and plain JS here.

import { check } from "k6";
import http from "k6/http";
import type { RefinedResponse, ResponseType } from "k6/http";
import { Rate } from "k6/metrics";
import { logger } from "../../utils/logger.ts";
import { PUBLISHER_URL, strEnv } from "./k6.ts";

export const API = `${PUBLISHER_URL}/api/v0`;
export const MCP_URL = strEnv("PERF_MCP_URL", "http://127.0.0.1:4240/mcp");
const TIMEOUT = strEnv("PERF_HTTP_TIMEOUT", "300s");
const JSON_HEADERS = { "Content-Type": "application/json" };

/** Mirrors FleetPackage in lib/fleet.ts. */
export interface FleetPackage {
   env: string;
   name: string;
   size: string;
   location: string;
   modelPath: string;
   source: string;
   report: string;
   weight: number;
   hot: boolean;
}

export interface FleetFile {
   envs: string[];
   packages: FleetPackage[];
   /** Template directories by size, for publishing copies and versions. */
   templates: Record<
      string,
      Array<{ version: string; dir: string; source: string; modelPath: string }>
   >;
}

type Res = RefinedResponse<ResponseType | undefined>;
type Tags = Record<string, string>;

/** Status codes an op expects besides 2xx (a 404 on an unserved v1 route, say). */
function record(op: string, res: Res, tags: Tags, alsoOk: number[] = []): Res {
   const ok = check(
      res,
      {
         [`${op} ok`]: (r) =>
            (r.status >= 200 && r.status < 300) || alsoOk.includes(r.status),
      },
      tags,
   );
   if (!ok) {
      logger.warn(
         `${op} -> ${res.status} ${String(res.body ?? "").slice(0, 300)}`,
      );
   }
   return res;
}

const envUrl = (env: string): string =>
   `${API}/environments/${encodeURIComponent(env)}`;
export const pkgUrl = (env: string, pkg: string): string =>
   `${envUrl(env)}/packages/${encodeURIComponent(pkg)}`;

const get = (op: string, url: string, tags: Tags): Res => {
   const t = { ...tags, op };
   return record(op, http.get(url, { tags: t, timeout: TIMEOUT }), t);
};

const send = (
   op: string,
   method: "POST" | "PUT" | "PATCH" | "DELETE",
   url: string,
   body: unknown,
   tags: Tags,
   alsoOk: number[] = [],
): Res => {
   const t = { ...tags, op };
   return record(
      op,
      http.request(method, url, body === null ? null : JSON.stringify(body), {
         headers: JSON_HEADERS,
         tags: t,
         timeout: TIMEOUT,
      }),
      t,
      alsoOk,
   );
};

// ── Operations ────────────────────────────────────────────────────────────

export const status = (tags: Tags): Res => get("status", `${API}/status`, tags);

export const listEnvironments = (tags: Tags): Res =>
   get("env_list", `${API}/environments`, tags);

export const getEnvironment = (env: string, tags: Tags): Res =>
   get("env_get", envUrl(env), tags);

export const listPackages = (env: string, tags: Tags): Res =>
   get("pkg_list", `${envUrl(env)}/packages`, tags);

export const getPackage = (p: FleetPackage, tags: Tags): Res =>
   get("pkg_get", pkgUrl(p.env, p.name), tags);

export const listModels = (p: FleetPackage, tags: Tags): Res =>
   get("models", `${pkgUrl(p.env, p.name)}/models`, tags);

export const getModel = (p: FleetPackage, tags: Tags): Res =>
   get("model_get", `${pkgUrl(p.env, p.name)}/models/${p.modelPath}`, tags);

export const listVersions = (p: FleetPackage, tags: Tags): Res =>
   get("versions", `${pkgUrl(p.env, p.name)}/versions`, tags);

export const listReports = (p: FleetPackage, tags: Tags): Res =>
   get("report_list", `${pkgUrl(p.env, p.name)}/reports`, tags);

export const getReport = (p: FleetPackage, tags: Tags): Res =>
   get("report_get", `${pkgUrl(p.env, p.name)}/reports/${p.report}`, tags);

export const query = (
   p: FleetPackage,
   view: string,
   tags: Tags,
   op = "query",
): Res =>
   send(
      op,
      "POST",
      `${pkgUrl(p.env, p.name)}/models/${p.modelPath}/query`,
      { query: `run: ${p.source} -> ${view}`, compactJson: true },
      tags,
   );

export const reload = (p: FleetPackage, tags: Tags): Res =>
   get("reload", `${pkgUrl(p.env, p.name)}?reload=true`, tags);

export const publish = (
   env: string,
   name: string,
   location: string,
   tags: Tags,
): Res =>
   send("publish", "POST", `${envUrl(env)}/packages`, { name, location }, tags);

export const deletePackage = (env: string, name: string, tags: Tags): Res =>
   send("delete", "DELETE", pkgUrl(env, name), null, tags);

export const setLatest = (
   env: string,
   name: string,
   version: string,
   tags: Tags,
): Res =>
   send("set_latest", "PUT", `${pkgUrl(env, name)}/latest`, { version }, tags);

export const archiveVersion = (
   env: string,
   name: string,
   version: string,
   tags: Tags,
): Res =>
   send(
      "archive",
      "PATCH",
      `${pkgUrl(env, name)}/versions/${version}`,
      { archived: true },
      tags,
   );

export const deleteVersion = (
   env: string,
   name: string,
   version: string,
   tags: Tags,
): Res =>
   send(
      "delete_version",
      "DELETE",
      `${pkgUrl(env, name)}/versions/${version}`,
      null,
      tags,
   );

/** get_context calls whose tool result was an error (they still answer 200). */
export const toolErrors = new Rate("perf_tool_errors");

let rpcId = 0;
/** MCP `get_context` over the stateless streamable-HTTP endpoint. */
export function getContext(
   p: FleetPackage,
   searchText: string,
   tags: Tags,
): Res {
   const t = { ...tags, op: "get_context" };
   const res = http.post(
      MCP_URL,
      JSON.stringify({
         jsonrpc: "2.0",
         id: ++rpcId,
         method: "tools/call",
         params: {
            name: "get_context",
            arguments: {
               scopes: [{ environment: p.env, package: p.name }],
               search_targets: [
                  { target_type: "measure", search_text: searchText },
               ],
            },
         },
      }),
      {
         headers: {
            "Content-Type": "application/json",
            Accept: "application/json, text/event-stream",
         },
         tags: t,
         timeout: TIMEOUT,
      },
   );
   // A tool error, and a JSON-RPC error, still answer 200: read the message.
   const body = String(res.body ?? "");
   const ok = check(
      res,
      { "get_context ok": (r) => r.status === 200 && rpcOk(body) },
      t,
   );
   toolErrors.add(!ok, t);
   if (!ok) logger.warn(`get_context -> ${res.status} ${body.slice(0, 300)}`);
   return res;
}

/**
 * Whether an MCP answer (plain JSON, or SSE `data:` lines) carries a result
 * that is not an error: no JSON-RPC `error`, no `result.isError`, and no tool
 * payload whose top level is `{"error": …}` (how get_context reports a
 * failure inside a resource).
 */
export function rpcOk(body: string): boolean {
   const payloads = body.trimStart().startsWith("{")
      ? [body]
      : body
           .split("\n")
           .filter((l) => l.startsWith("data:"))
           .map((l) => l.slice(5).trim());
   for (const raw of payloads) {
      let msg: {
         error?: unknown;
         result?: {
            isError?: boolean;
            content?: Array<{ text?: string; resource?: { text?: string } }>;
         };
      };
      try {
         msg = JSON.parse(raw);
      } catch {
         continue;
      }
      if (msg.error !== undefined) return false;
      // A notification or progress event ahead of the response: keep reading.
      if (!msg.result) continue;
      if (msg.result.isError) return false;
      for (const c of msg.result.content ?? []) {
         const text = c.resource?.text ?? c.text;
         if (!text || !text.startsWith("{")) continue;
         try {
            if ((JSON.parse(text) as { error?: unknown }).error !== undefined)
               return false;
         } catch {
            // Not JSON: plain text content is a result.
         }
      }
      return true;
   }
   return false;
}

// ── Picking ───────────────────────────────────────────────────────────────

/** A stable hash of an integer to [0, 1), so picks repeat run to run. */
export function unit(n: number): number {
   let x = (n + 0x9e3779b9) >>> 0;
   x = Math.imul(x ^ (x >>> 16), 0x85ebca6b) >>> 0;
   x = Math.imul(x ^ (x >>> 13), 0xc2b2ae35) >>> 0;
   return ((x ^ (x >>> 16)) >>> 0) / 4294967296;
}

/** Cumulative weights for {@link pickWeighted}. */
export function cumulative(weights: number[]): number[] {
   let c = 0;
   const total = weights.reduce((a, b) => a + b, 0);
   return weights.map((w) => (c += w / total));
}

/** Index of the bucket `u` (in [0, 1)) falls in. */
export function pickWeighted(cum: number[], u: number): number {
   let lo = 0;
   let hi = cum.length - 1;
   while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (u < cum[mid]!) hi = mid;
      else lo = mid + 1;
   }
   return lo;
}

/** A k6 threshold set that keeps one submetric per op (latency never fails a run). */
export function opThresholds(
   ops: string[],
   extra: Tags[] = [{}],
): Record<string, string[]> {
   const maxErrorRate = strEnv("PERF_MAX_ERROR_RATE", "0.05");
   const out: Record<string, string[]> = {
      [`http_req_failed{phase:measure}`]: [`rate<=${maxErrorRate}`],
   };
   for (const e of extra) {
      for (const op of ops) {
         const tagStr = Object.entries({ phase: "measure", op, ...e })
            .map(([k, v]) => `${k}:${v}`)
            .join(",");
         out[`http_req_duration{${tagStr}}`] = ["max>=0"];
         out[`http_reqs{${tagStr}}`] = ["count>=0"];
         out[`http_req_failed{${tagStr}}`] = ["rate>=0"];
      }
   }
   return out;
}
