// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Merging into `main` through its merge queue, as the agent Apps
// (docs/agents/github-apps.md, section 7).
//
// With PUBLISHER_AGENT_IDENTITY=apps and PUBLISHER_AGENT_MAIN_MERGE=queue,
// merge-when-green.mjs no longer merges a PR into `main` with the
// maintainer's `--admin`. Once the PR's required checks pass and the gate
// below is met at the pinned head, the reviewer App:
//
//   1. posts an approving review on that commit (`commit_id`), which meets
//      main-2's one required approval; a code-owned file still needs the code
//      owner's own GitHub review at the head, which no App can give;
//   2. adds the PR to the merge queue with `enqueuePullRequest`, pinned by
//      `expectedHeadOid`, so a head that moved is refused by GitHub too.
//
// The queue then runs main's required checks on the merge group and squashes
// it. The reviewer App approves only what the independent reviewer passed:
// its `review` marker at the head, at no lower tier than review-tier.mjs
// computes from the diff, and a `security-review` marker on a security path
// or a high-tier change, each from the reviewer App or a maintainer
// (identities.mjs, trustedMarkerAuthor).
//
// Unset, or with the Apps off, nothing here runs and `main` merges as before.

import { appsOn, IDENTITIES, trustedMarkerAuthor } from "./identities.mjs";
import { isTransient, TransientError } from "./required-checks.mjs";
import { below, computeTier } from "./review-tier.mjs";

export const MAIN_MERGE_ENV = "PUBLISHER_AGENT_MAIN_MERGE";

/**
 * Whether PRs into `main` go through the merge queue as the reviewer App.
 * Throws when the queue is asked for without the Apps, so a half-set
 * environment never falls back to the maintainer's `--admin` unnoticed.
 */
export function queueOn(env = process.env) {
  const want = env[MAIN_MERGE_ENV];
  if (want === undefined || want === "") return false;
  if (want !== "queue") throw new Error(`${MAIN_MERGE_ENV} takes "queue" or nothing, not ${JSON.stringify(want)}`);
  if (!appsOn(env)) {
    throw new Error(`${MAIN_MERGE_ENV}=queue needs PUBLISHER_AGENT_IDENTITY=apps: the reviewer App approves and enqueues`);
  }
  return true;
}

/**
 * The comments whose markers count: not hidden, by the reviewer App's bot or a
 * maintainer by user id. Comments come from identities.mjs's prComments, which
 * reads each author's type and id. Each is returned with the association
 * newestMarker filters on set to MEMBER, because the App's own is CONTRIBUTOR
 * and the allowlist has already decided who counts. (After #2940, markers.mjs
 * makes this check itself and the shim goes.)
 */
export function trustedComments(comments, ids = IDENTITIES) {
  return (comments ?? [])
    .filter((c) => !c.isMinimized && !c.lastEditedAt && trustedMarkerAuthor(c.author, ids))
    .map((c) => ({ ...c, authorAssociation: "MEMBER" }));
}

/**
 * What the reviewer App still needs before it approves `head`: a list of
 * reasons, empty when it may. `newestMarker` is merge-when-green's marker
 * reader; `tier` is review-tier.mjs's verdict on the diff; `secure` the
 * changed security paths.
 */
export function gateMissing({ head, comments, tier, secure, newestMarker }) {
  const short = head.slice(0, 10);
  const missing = [];
  const review = newestMarker({ kind: "review", head, comments });
  const want = `"<!-- review: pass @${short} tier: ${tier.tier} -->"`;
  if (review?.verdict !== "pass") missing.push(`the independent review marker ${want}`);
  else if (!review.tier) missing.push(`a tier in the review marker (${tier.tier}); the form is ${want}`);
  else if (below(review.tier, tier.tier)) {
    missing.push(`a ${tier.tier}-tier review: the marker claims ${review.tier} (${tier.reasons.slice(0, 3).join("; ")})`);
  }
  const high = tier.tier === "high" || review?.tier === "high";
  const security = newestMarker({ kind: "security-review", head, comments });
  if ((secure.length || high) && security?.verdict !== "pass") {
    const shown = secure.length ? `security paths: ${secure.slice(0, 3).join(", ")}${secure.length > 3 ? ", ..." : ""}` : "a high-tier change";
    missing.push(`an agent security review marker "<!-- security-review: pass @${short} -->" (${shown})`);
  }
  return missing;
}

/** Run `gh`, throwing TransientError for an outage. */
function call(gh, args, opts) {
  const r = gh(args, opts);
  if (isTransient(r)) throw new TransientError(`gh ${args.slice(0, 2).join(" ")}: ${r.stderr.trim().split("\n").pop()}`);
  return r;
}

/** review-tier.mjs's verdict on the PR's diff, read from GitHub. */
export function diffTier(gh, pr) {
  const r = call(gh, [
    "api", "--paginate", `repos/{owner}/{repo}/pulls/${pr}/files`,
    "--jq", ".[] | {file: .filename, status, patch, previous: .previous_filename} | tojson",
  ]);
  if (r.status !== 0) throw new Error(`could not read the PR's diff for its review tier (gh exited ${r.status})`);
  const diff = r.stdout.split("\n").filter(Boolean).map((l) => JSON.parse(l));
  // GitHub omits `patch` for a large or binary file: such a file is read as high tier.
  return computeTier(diff.map((f) => ({
    ...f,
    previous: f.previous ?? undefined,
    ...(f.patch == null && f.status !== "removed" ? { noPatch: true } : {}),
  })));
}

const ENQUEUE = `mutation($id: ID!, $oid: GitObjectID!) {
  enqueuePullRequest(input: { pullRequestId: $id, expectedHeadOid: $oid }) { mergeQueueEntry { state position } }
}`;

const STATE = `query($owner: String!, $repo: String!, $pr: Int!) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $pr) { state headRefOid isInMergeQueue mergeQueueEntry { state position } }
  }
}`;

const lastLine = (r) => String(r.stderr || r.stdout).trim().split("\n").pop();

/**
 * Approve `head` as the reviewer App and add the PR to the merge queue pinned
 * to it. `env` is the reviewer App's (`GH_TOKEN`). Returns `{ ok, why }`;
 * throws TransientError on an outage, after which the caller reads the PR
 * again (an approval or an entry may have landed).
 */
export function approveAndEnqueue({ gh, pr, head, env, body }) {
  const opts = { env };
  const approve = call(gh, [
    "api", "-X", "POST", `repos/{owner}/{repo}/pulls/${pr}/reviews`,
    "-f", `commit_id=${head}`, "-f", "event=APPROVE", "-f", `body=${body}`,
  ], opts);
  if (approve.status !== 0) return { ok: false, why: `approval refused: ${lastLine(approve)}` };
  const id = call(gh, ["pr", "view", String(pr), "--json", "id", "--jq", ".id"], opts);
  if (id.status !== 0 || !id.stdout.trim()) return { ok: false, why: `could not read the PR's node id: ${lastLine(id)}` };
  const q = call(gh, [
    "api", "graphql", "-f", `query=${ENQUEUE}`, "-f", `id=${id.stdout.trim()}`, "-f", `oid=${head}`,
    "--jq", ".data.enqueuePullRequest.mergeQueueEntry.state",
  ], opts);
  if (q.status !== 0) return { ok: false, why: `merge queue refused: ${lastLine(q)}` };
  return { ok: true, why: `approved at ${head.slice(0, 10)} and queued (${q.stdout.trim() || "entry"})` };
}

/** A PR's state as the queue sees it: `{ state, headRefOid, isInMergeQueue, mergeQueueEntry }`. */
export function queueState(gh, pr) {
  const r = call(gh, [
    "api", "graphql", "-F", "owner={owner}", "-F", "repo={repo}", "-F", `pr=${Number(pr)}`,
    "-f", `query=${STATE}`, "--jq", ".data.repository.pullRequest",
  ]);
  if (r.status !== 0) throw new Error(`could not read #${pr}'s merge queue state: ${lastLine(r)}`);
  return JSON.parse(r.stdout);
}

/**
 * What a queued PR's state means for merge-when-green: "merged" at the pin,
 * "wait" while it is in the queue, "skip" once it left the queue unmerged or
 * merged at another head.
 */
export function queuedDecision(s, pinned) {
  const short = pinned.slice(0, 10);
  if (s.state === "MERGED") {
    return s.headRefOid === pinned
      ? { action: "merged", why: `merged by the queue at ${short}` }
      : { action: "skip", why: `merged at ${String(s.headRefOid).slice(0, 10)}, not the pinned ${short}` };
  }
  if (s.isInMergeQueue) return { action: "wait", why: `in the merge queue (${s.mergeQueueEntry?.state ?? "queued"})` };
  if (s.headRefOid !== pinned) return { action: "skip", why: `left the merge queue: head moved to ${String(s.headRefOid).slice(0, 10)}` };
  return {
    action: "skip",
    why: `left the merge queue unmerged (${s.state}): a check failed on the merge group, or it was removed; see the PR's timeline`,
  };
}
