// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The status checks a branch's rulesets require, and whether a PR's checks
// satisfy them. Shared by the release scripts that merge PRs, so each reads the
// rules the same way.
//
//   requiredCheckNames(branch, gh?)  -> the context names, from the rulesets on `branch`
//   checksVerdict(checks, required)  -> { state: "pass" | "fail" | "pending", names, missing }
//
// `gh` is a function taking gh's argument list and returning
// `{ status, stdout, stderr }`; ghRun is the real one.

import { spawnSync } from "node:child_process";

/** Run `gh`; returns `{ status, stdout, stderr }`. */
export function ghRun(args) {
  const r = spawnSync("gh", args, { encoding: "utf8", maxBuffer: 64 << 20 });
  return { status: r.status ?? 1, stdout: r.stdout ?? "", stderr: r.stderr ?? "" };
}

/** GitHub could not be reached or answered 5xx: wait and ask again, never decide on it. */
export class TransientError extends Error {}

// Network failures as gh reports them on stderr.
const NETWORK =
  /ENOTFOUND|EAI_AGAIN|ECONNRESET|ECONNREFUSED|ETIMEDOUT|error connecting to|could not resolve host|i\/o timeout|TLS handshake timeout|connection reset by peer/i;
// The HTTP status gh prints on stderr for a failed API call.
const SERVER_ERROR = /\bHTTP 5\d\d\b/;
// A rate limit: a 429, GitHub's primary or secondary rate-limit message (a
// 403, or a GraphQL error), or a Retry-After on a 403 or 429. A Retry-After
// on any other status (a 422, say) is not one.
const RATE_LIMIT = /\bHTTP 429\b|rate limit exceeded|secondary rate limit|abuse detection/i;
const RETRY_AFTER = /\bHTTP (?:403|429)\b[\s\S]*\bretry-after\b|\bretry-after\b[\s\S]*\bHTTP (?:403|429)\b/i;

/**
 * Whether a failed `gh` call failed because GitHub was unreachable, answered
 * 5xx, or limited the rate. Only stderr is read: stdout is the payload, which
 * may say anything.
 */
export function isTransient(r) {
  const err = String(r.stderr ?? "");
  return r.status !== 0 && (NETWORK.test(err) || SERVER_ERROR.test(err) || RATE_LIMIT.test(err) || RETRY_AFTER.test(err));
}

// A git transport failure, as git reports it on stderr. An HTTP status git
// reports counts only when it is a 5xx or a 429.
const GIT_NETWORK =
  /could not resolve host|failed to connect|connection (?:timed out|refused|reset)|operation timed out|early EOF|remote end hung up unexpectedly|RPC failed; HTTP 5\d\d|returned error: (?:429|5\d\d)|TLS handshake|\bSSL\b|SSL_ERROR|gnutls/i;
// A status git reports that is the remote's answer, not an outage.
const GIT_PERMANENT = /RPC failed; HTTP (?:[1-4]\d\d)|returned error: (?:4(?!29)\d\d)/i;

/** Whether a failed git command against a remote failed in transport (an outage), not on its merits. */
export function isGitTransient(r) {
  const err = String(r.stderr ?? "");
  return r.status !== 0 && !GIT_PERMANENT.test(err) && GIT_NETWORK.test(err);
}

/**
 * The status-check context names the rulesets on `branch` require
 * (`GET /repos/{owner}/{repo}/rules/branches/{branch}`), every ruleset that
 * applies to the branch included. Throws TransientError on an outage and Error
 * on any other failure; an empty list means the rules require no checks.
 */
export function requiredCheckNames(branch, gh = ghRun) {
  const args = [
    "api", "--paginate", `repos/{owner}/{repo}/rules/branches/${encodeURIComponent(branch)}`,
    "--jq", '.[] | select(.type == "required_status_checks") | .parameters.required_status_checks[].context',
  ];
  const r = gh(args);
  if (isTransient(r)) throw new TransientError(`rules for ${branch}: ${r.stderr.trim().split("\n").pop()}`);
  if (r.status !== 0) throw new Error(`could not read the rules for ${branch}: ${r.stderr.trim()}`);
  return [...new Set(r.stdout.split(/\r?\n/).map((l) => l.trim()).filter(Boolean))];
}

/** How bad a check is: a failure, then pending or unknown, then a pass or skip. */
const rank = (c) => {
  if (c.bucket === "fail" || c.bucket === "cancel") return 3;
  if (c.bucket === "pass" || c.bucket === "skipping") return 1;
  if (!c.bucket && /^(success|skipped|skipping)$/i.test(String(c.state ?? ""))) return 1;
  return 2;
};

/**
 * The newest run of each workflow and check name (the worse on a tie), in the
 * order first seen. A queued run has no real start time, so it is the newest.
 * checksVerdict reads only these, so a list reduced by it has the same verdict.
 */
export function newestPerRun(checks) {
  const t = (x) => (!x.startedAt || x.startedAt.startsWith("0001") ? "9999" : x.startedAt);
  const perRun = new Map();
  for (const c of checks) {
    const key = `${c.workflow ?? ""}\u0000${c.name}`;
    const seen = perRun.get(key);
    if (!seen || t(c) > t(seen) || (t(c) === t(seen) && rank(c) > rank(seen))) perRun.set(key, c);
  }
  return [...perRun.values()];
}

/**
 * The state of the checks `gh pr checks --json name,bucket,state,startedAt,workflow`
 * reports: "pass", "fail" or "pending". The newest run of each workflow and name
 * decides (the worse on a tie), so a run a newer run replaced does not count;
 * then, per name, the worst across workflows, so two workflows' checks of one
 * name cannot hide each other. A check that succeeded or was skipped passes.
 *
 * With `required`, only those names count, and one that has not reported is
 * pending and listed in `missing`: a rerun removes an aggregate check until it
 * reports again. With no checks at all the state is pending.
 */
export function checksVerdict(checks, required) {
  const newest = new Map();
  for (const c of newestPerRun(checks)) {
    const seen = newest.get(c.name);
    if (!seen || rank(c) > rank(seen)) newest.set(c.name, c);
  }
  let missing = [];
  if (required) {
    const want = new Set(required);
    missing = required.filter((n) => !newest.has(n));
    for (const n of [...newest.keys()]) if (!want.has(n)) newest.delete(n);
  }
  if (newest.size === 0 && !missing.length) return { state: "pending", names: [], missing };
  const worst = (r) => [...newest.values()].filter((c) => rank(c) === r).map((c) => c.name);
  const failed = worst(3);
  if (failed.length) return { state: "fail", names: failed, missing };
  const pending = [...worst(2), ...missing.map((n) => `${n} (not reported)`)];
  if (pending.length) return { state: "pending", names: pending, missing };
  return { state: "pass", names: [], missing };
}
