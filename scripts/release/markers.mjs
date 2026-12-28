// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one definition of every branch name and comment the release gate reads
// (docs/release-process.md). Each format lives here once, with the check of
// who may post it; merge-when-green.mjs, branch-watch.mjs and the quarantine
// scripts import it, and a drift spec (markers.spec.ts) fails when another
// file under scripts/ defines its own.
//
//   RELEASE_BRANCH, releaseMinor(ref)      release/<minor>, minor x.y or x.y.z
//   SYNC_BRANCH, syncBranch(ref)           sync/<minor>-<main sha10>, a sync of main into release/<minor>
//   newestMarker, newestMarkerAnywhere, markerAtHead
//                                          <!-- review|security-review: pass|fail @<full sha>[ tier: t][ part: i/n][ checks: a=pass,...][ plan: p][ design: id,...] -->
//   formatMarker, formatMarkers            the same, written; formatMarkers in parts when a comment cannot hold it
//   newestBatchRecord, formatBatchRecord   Batch record (release/<minor>): ..., one record for PRs checked together
//   newestGroupMarker, formatGroupMarker   <!-- group-checks: pass|fail base: ... prs: ... tree: ...[ part: i/n] checks: ... -->,
//                                          the one check run of PRs landed as a group (merge-group.mjs);
//                                          formatGroupMarkers writes it in parts, as formatMarkers does
//   maintainerStatement, maintainerLine    Maintainer review (YYYY-MM-DD): approved at head <full sha>
//   designStatement, designApprovalLinks   Maintainer design approval (YYYY-MM-DD): <what changes>, and a PR's
//                                          "Design approved: <comment link>" lines
//   exceptionLogged                        a named exception, docs/process-decisions/exceptions/<pr>.md
//   SECURITY_REVIEW_LINE, approvesQuarantine   Security-review: approved (a backstop quarantine)
//   markerAuthorTrusted                    whose comment counts
//   PLATFORM_LABEL, PLATFORM_CHECK         cross-platform; Cross Platform Tests / Platform: (macOS, Windows)
//   platformAtHead                         that check on one commit: pass, fail, pending or none
//
// Who counts: with the agent Apps on (PUBLISHER_AGENT_IDENTITY=apps), the
// reviewer App's bot or a maintainer by user id (identities.mjs,
// trustedMarkerAuthor). Off, today's rule for each format, which its caller
// passes (a member with write access for gate markers, the named accounts for
// the quarantine line).

import { appsOn, IDENTITIES, isMaintainer, trustedMarkerAuthor } from "./identities.mjs";
import { checksVerdict } from "./required-checks.mjs";

// ---- Branches --------------------------------------------------------------

/** A release branch: `release/<minor>`, the minor `x.y` or a patch line `x.y.z`. */
export const RELEASE_BRANCH = /^release\/(\d+\.\d+(?:\.\d+)?)$/;

/**
 * A sync of `main` into a release branch: `sync/<minor>-<first 10 of main's
 * sha>`, one branch per sync so two never collide. The name alone exempts
 * nothing: merge-when-green.mjs checks the head merges that sha and compares it with a clean merge.
 */
export const SYNC_BRANCH = /^sync\/(\d+\.\d+(?:\.\d+)?)-([0-9a-f]{10})$/;

/** The minor a release branch carries, or null. */
export const releaseMinor = (ref) =>
  String(ref ?? "").match(RELEASE_BRANCH)?.[1] ?? null;

/** `{ minor, sha }` of a sync branch's name, or null. */
export function syncBranch(ref) {
  const m = String(ref ?? "").match(SYNC_BRANCH);
  return m ? { minor: m[1], sha: m[2] } : null;
}

/** The sync branch for `minor` at `main`'s `sha`. */
export const syncBranchName = (minor, sha) =>
  `sync/${minor}-${String(sha).slice(0, 10)}`;

// ---- Authors ---------------------------------------------------------------

/** Comment and review authors whose markers count, with the Apps off. */
export const MEMBERS = new Set(["OWNER", "MEMBER", "COLLABORATOR"]);

const login = (s) =>
  String(s ?? "")
    .replace(/^@/, "")
    .toLowerCase();

/**
 * Whether a comment's author may post a gate marker. Apps on: the reviewer
 * App's bot or a maintainer by user id. Off: a member (author association)
 * that `canWrite` accepts.
 */
export function markerAuthorTrusted({
  author,
  authorAssociation,
  canWrite = () => true,
  env = process.env,
}) {
  if (appsOn(env)) return trustedMarkerAuthor(author);
  return MEMBERS.has(authorAssociation) && canWrite(login(author?.login));
}

// ---- Gate markers ----------------------------------------------------------

/**
 * A review marker's `plan:` when the PR's edits to release plans only record what
 * was already decided. Any other value, or none, and the maintainer is asked.
 */
export const PLAN_RECORDS_ONLY = "records-only";

/** The gate marker kinds. */
export const MARKER_KINDS = ["review", "security-review"];

/** A gate marker, written: `<!-- <kind>: <verdict> @<full sha>[ tier: <t>][ part: <i>/<n>][ checks: a=pass,...][ plan: <p>][ design: <id>,...] -->`. */
export function formatMarker({ kind, verdict = "pass", sha, tier, part, checks, plan, design }) {
  const list = checks?.length
    ? ` checks: ${checks.map((c) => (c.includes("=") ? c : `${c}=pass`)).join(",")}`
    : "";
  return `<!-- ${kind}: ${verdict} @${sha}${tier ? ` tier: ${tier}` : ""}${part ? ` part: ${part}` : ""}${list}${plan ? ` plan: ${plan}` : ""}${design?.length ? ` design: ${design.join(",")}` : ""} -->`;
}

/** The longest marker written whole. GitHub's comment holds 65,536 characters; the rest is for the reviewer's words. */
export const MARKER_LIMIT = 60_000;

/** `write(checks, part)` once, whole, or, when that is past MARKER_LIMIT, once per part, in the order to post them. */
function inParts(checks, write) {
  const whole = write(checks);
  if (whole.length <= MARKER_LIMIT) return [whole];
  const room = MARKER_LIMIT - write([], "999/999").length - " checks: ".length;
  const lists = [[]];
  let used = 0;
  for (const c of checks) {
    if (used && used + c.length + 1 > room) {
      lists.push([]);
      used = 0;
    }
    lists.at(-1).push(c);
    used += c.length + 1;
  }
  return lists.map((list, i) => write(list, `${i + 1}/${lists.length}`));
}

/** formatMarker's text, or, when one comment cannot hold it, its parts: one comment each, posted in this order. */
export const formatMarkers = (marker) =>
  inParts((marker.checks ?? []).map((c) => (c.includes("=") ? c : `${c}=pass`)), (checks, part) => formatMarker({ ...marker, checks, part }));

/** Why a marker that lists one check two times does not count. */
const TWICE = "marker names a check twice";

/**
 * Reads markers posted in parts, oldest first: `{ results, why? }` of the
 * marker as far as it is posted, `why` when it does not count. Part 1 opens a
 * marker, and each next part must come straight after the one before it with
 * the same `same` (author, head, verdict and every other field) and the same
 * n. Until the last part it does not count, and no older marker does either.
 * `null` is any marker without a part: it ends the one that was open.
 */
function partReader() {
  let open = null;
  return (part, same, results) => {
    const before = open;
    open = null;
    if (!part) return { results };
    const [i, n] = part.split("/").map(Number);
    const key = JSON.stringify([n, same]);
    if (i !== 1 && (before?.key !== key || before.next !== i)) {
      return { results, why: `marker part ${part} does not follow part ${i - 1}/${n} of the same marker; post all its parts again, in order` };
    }
    const earlier = i === 1 ? {} : before.results;
    if (Object.keys(results).some((c) => Object.hasOwn(earlier, c))) return { results, why: TWICE };
    const all = { ...earlier, ...results };
    if (i === n) return { results: all };
    open = { key, next: i + 1, results: all };
    return { results: all, why: `marker has only ${i} of its ${n} parts` };
  };
}

/** The comments a gate reads: not hidden, by a trusted author (markerAuthorTrusted), and with the Apps on, never edited. */
function* gateComments({ comments, canWrite, env }) {
  for (const c of comments ?? []) {
    if (c.isMinimized) continue;
    if (appsOn(env) && (c.lastEditedAt || c.editor)) continue;
    const { author, authorAssociation } = c;
    if (markerAuthorTrusted({ author, authorAssociation, canWrite, env })) yield c;
  }
}

/** Why a marker naming only a prefix of the head does not count. */
export const SHORT_SHA = "marker names a short sha; post the full sha";

/** A marker's `a=pass,b=fail` list as an object, or null when it names a check twice: which result holds is not said. */
function checkResults(list) {
  const items = list.split(",").map((x) => x.trim()).filter(Boolean).map((x) => {
    const at = x.lastIndexOf("=");
    return [x.slice(0, at), x.slice(at + 1)];
  });
  return new Set(items.map(([c]) => c)).size === items.length ? Object.fromEntries(items) : null;
}

/**
 * The newest marker of `kind` naming `head`, not hidden, by a trusted author
 * (markerAuthorTrusted): `{ verdict, tier?, plan?, design?, checks, results, why? }`, or null.
 * A marker names a commit by its full 40-character sha, compared for
 * equality: a prefix names every commit that shares it. Anything that looks
 * like a marker of the kind and names the head counts, whatever surrounds the
 * sha; one that is not exactly a pass reads as a fail, so a malformed fail
 * never leaves an earlier pass standing. That covers a check named twice, and a near miss of the form
 * too: a space before the colon, no `@`, no closing `-->`, a verdict like
 * `pass-ish`, and a sha of 7 to 39 characters that begins the head, which
 * reads as a fail with `why` SHORT_SHA. A marker in parts is one marker, at its
 * last part, and a fail with `why` until then (partReader). With the agent Apps on, an edited
 * comment counts for nothing: the identity GitHub shows is the comment's
 * first author, not its editor.
 */
export function newestMarker({ kind, head, comments, canWrite, env }) {
  return readMarkers({ kind, comments, canWrite, env, counts: (named) => named === head, head });
}

/**
 * The newest marker of `kind` at ANY head, by newestMarker's rules, with the
 * `head` it names, or null. It says only whether a PR's last word was a pass:
 * a pass here is a pass at that head, never at another.
 */
export function newestMarkerAnywhere({ kind, comments, canWrite, env }) {
  return readMarkers({ kind, comments, canWrite, env, counts: () => true });
}

function readMarkers({
  kind,
  comments,
  counts,
  head = null,
  canWrite = () => true,
  env = process.env,
}) {
  if (!MARKER_KINDS.includes(kind)) throw new Error(`unknown marker kind ${kind}`);
  const loose = new RegExp(
    `<!--\\s*${kind}\\s*:?\\s*([^\\s@]*)\\s*@?\\s*([0-9a-f]{7,40})(?![0-9a-f])([\\s\\S]*?)(?:-->|$)`,
    "gi",
  );
  const strict = new RegExp(
    `^<!--\\s*${kind}:\\s*(pass)\\s*@([0-9a-f]{40})(?![0-9a-f])([\\s\\S]*?)-->$`,
  );
  const item = "[^\\s,=]+=[a-z]+";
  const checksRe = new RegExp(
    `^\\s*(?:tier:\\s*(low|medium|high)\\s*)?(?:part:\\s*([1-9]\\d*/[1-9]\\d*)\\s*)?(?:checks:\\s*(${item}(?:\\s*,\\s*${item})*)\\s*)?(?:plan:\\s*([a-z-]+)\\s*)?(?:design:\\s*(\\d+(?:,\\d+)*)\\s*)?$`,
  );
  let found = null;
  const readPart = partReader();
  for (const c of gateComments({ comments, canWrite, env })) {
    for (const near of String(c.body ?? "").matchAll(loose)) {
      const named = near[2].toLowerCase();
      if (!counts(named)) {
        // Only to say why it does not count: a prefix never passes.
        if (named.length < 40 && head?.startsWith(named)) {
          found = { verdict: "fail", checks: [], results: {}, why: SHORT_SHA };
          readPart(null);
        }
        continue;
      }
      const m = near[0].match(strict);
      const rest = m?.[3].match(checksRe);
      const [, tier, part, list, plan, design] = rest ?? [];
      const own = checkResults(list ?? "");
      const ok = m && rest && own;
      const { results, why } = readPart(ok ? part : null, [login(c.author?.login), named, tier, plan, design], own ?? {});
      found = {
        verdict: ok && !why ? "pass" : "fail",
        ...(head === null ? { head: named } : {}),
        ...(tier ? { tier } : {}),
        ...(plan ? { plan } : {}),
        ...(design ? { design: design.split(",") } : {}),
        checks: Object.keys(results),
        results,
        ...(why || !own ? { why: why ?? TWICE } : {}),
      };
    }
  }
  return found;
}

/** Whether a comment was ever edited: its author may not have written what it says. */
const edited = (c) => Boolean(c.includesCreatedEdit || c.lastEditedAt || c.editor);

/** Whether a comment is the maintainer's account's or the reviewer App's. */
const ours = ({ author }, env) =>
  trustedMarkerAuthor(author) ||
  (!appsOn(env) && IDENTITIES.maintainers.some((m) => login(m.login) === login(author?.login)));

/**
 * newestMarker, and, when that is a pass, the newest one in an unedited comment
 * from the maintainer's account or the reviewer App. It is what stands in for
 * the maintainer's own approval; a fail by any trusted author still voids it.
 */
export function maintainerMarker(opts) {
  const newest = newestMarker(opts);
  if (newest?.verdict !== "pass") return newest;
  return newestMarker({ ...opts, comments: opts.comments.filter((c) => !edited(c) && ours(c, opts.env)) });
}

/** Whether the newest marker of `kind` naming `head` says pass. */
export function markerAtHead(opts) {
  return newestMarker(opts)?.verdict === "pass";
}

// ---- Batch records ---------------------------------------------------------

// One record for PRs merged as a batch: stacked on one another, reviewed each
// at its own head, and checked once, together, on the combined commit. It is
// a comment's whole body, on the batch's last PR, one line per PR in merge
// order. Only landing-report.mjs reads it, and verifies it against the branch.
const BATCH_CLAIM = "checks ran once, on the combined commit, not at each PR's head";
const BATCH_NEAR = /^\W*batch\W*record\W*(?:\(|withdrawn\b)/im;
const BATCH_HEADER = /^Batch record \((release\/[\d.]+)\): (.*)$/;
const BATCH_PR = /^#([1-9]\d*) reviewed ([0-9a-f]{40}) merged ([0-9a-f]{40}) security (none|pass)$/;

/** A batch record, written: `{ branch, commit, tree, prs: [{ number, reviewed, merged, security }], results }`. */
export function formatBatchRecord({ branch, commit, tree, prs, results }) {
  return [
    `Batch record (${branch}): ${BATCH_CLAIM}`,
    `commit ${commit}`,
    `tree ${tree}`,
    ...prs.map((p) => `#${p.number} reviewed ${p.reviewed} merged ${p.merged} security ${p.security}`),
    `checks ${Object.entries(results).map(([c, r]) => `${c}=${r}`).join(",")}`,
  ].join("\n");
}

/** The record a comment's whole body holds, exactly, or null. */
function parseBatchRecord(body) {
  const lines = String(body).trimEnd().split(/\r?\n/);
  if (lines.length < 5) return null;
  const header = lines[0].match(BATCH_HEADER);
  const commit = lines[1].match(/^commit ([0-9a-f]{40})$/)?.[1];
  const tree = lines[2].match(/^tree ([0-9a-f]{40})$/)?.[1];
  const checks = lines.at(-1).match(/^checks (\S+)$/)?.[1].split(",");
  if (!header || releaseMinor(header[1]) === null || header[2] !== BATCH_CLAIM) return null;
  // As in a review marker, a spec file that ran no test is `skipped`: shown, not a failure.
  if (!commit || !tree || !checks?.every((c) => /^(?:[^\s,=]+=pass|spec:[^\s,=]+=skipped)$/.test(c))) return null;
  const rows = lines.slice(3, -1).map((l) => l.match(BATCH_PR));
  if (rows.length < 2 || rows.includes(null)) return null;
  const prs = rows.map((m) => ({ number: Number(m[1]), reviewed: m[2], merged: m[3], security: m[4] }));
  if (new Set(prs.map((p) => p.number)).size !== prs.length) return null;
  const results = checks.map((c) => c.split("="));
  const names = results.map(([c]) => c);
  if (new Set(names).size !== names.length) return null;
  return { branch: header[1], commit, tree, prs, results: Object.fromEntries(results) };
}

/**
 * The newest batch record among a PR's comments, by the rules newestMarker
 * reads a marker by, or null. A comment that looks like one and is not in the
 * exact form is `{ malformed: true }`, so it never leaves an older one
 * standing. What it says is only a claim until landing-report.mjs verifies it.
 */
export function newestBatchRecord({ comments, canWrite = () => true, env = process.env }) {
  let found = null;
  for (const c of gateComments({ comments, canWrite, env })) {
    const body = String(c.body ?? "");
    if (BATCH_NEAR.test(body)) found = parseBatchRecord(body) ?? { malformed: true };
  }
  return found;
}

// ---- Group checks ----------------------------------------------------------

// The one check run of a group of PRs, on their combined version, before any
// of them lands: a comment on the group's last PR. merge-group.mjs writes it,
// and makes the combined version again before it takes the marker's word.
const GROUP_NEAR = /<!--\s*group-checks[\s\S]*?(?:-->|$)/gi;
const GROUP_MARKER =
  /^<!-- group-checks: (pass|fail) base: (release\/[\d.]+)@([0-9a-f]{40}) prs: (#[1-9]\d*@[0-9a-f]{40}(?:,#[1-9]\d*@[0-9a-f]{40})*) tree: ([0-9a-f]{40})(?: part: ([1-9]\d*\/[1-9]\d*))? checks: ([^\s,=]+=[a-z]+(?:,[^\s,=]+=[a-z]+)*) -->$/;

/** A group's marker, written: `{ verdict, branch, base, prs: [{ pr, head }], tree, results }`. */
export const formatGroupMarker = (marker) => groupText(marker, listed(marker.results));

/** formatGroupMarker's text, or its parts, as formatMarkers. */
export const formatGroupMarkers = (marker) => inParts(listed(marker.results), (checks, part) => groupText(marker, checks, part));

const listed = (results) => Object.entries(results).map(([c, r]) => `${c}=${r}`);

function groupText({ verdict, branch, base, prs, tree }, checks, part) {
  return `<!-- group-checks: ${verdict} base: ${branch}@${base} prs: ${prs.map((p) => `#${p.pr}@${p.head}`).join(",")} tree: ${tree}${part ? ` part: ${part}` : ""} checks: ${checks.join(",")} -->`;
}

/**
 * The group markers among a PR's comments, oldest first, each as
 * formatGroupMarker takes it, or `{ why }` when it does not count, as one in
 * parts does not before its last (partReader). It counts only from an author maintainerMarker takes, in an unedited
 * comment.
 */
export function groupMarkers({ comments, canWrite = () => true, env = process.env }) {
  const all = [];
  const readPart = partReader();
  for (const c of gateComments({ comments, canWrite, env })) {
    for (const [near] of String(c.body ?? "").matchAll(GROUP_NEAR)) {
      const m = near.match(GROUP_MARKER);
      const own = m && checkResults(m[7]);
      const counts = own && ours(c, env) && !edited(c);
      const { results, why } = readPart(counts ? m[6] : null, [login(c.author?.login), ...(m ?? []).slice(1, 6)], own ?? {});
      if (!ours(c, env)) all.push({ why: "the newest one is not from the maintainer's account or the reviewer App" });
      else if (edited(c)) all.push({ why: "the newest one is in an edited comment" });
      else if (!own) all.push({ why: "the newest one is not in the exact form, or names a check twice" });
      else if (why) all.push({ why });
      else {
        all.push({
          verdict: m[1], branch: m[2], base: m[3],
          prs: m[4].split(",").map((p) => ({ pr: Number(p.slice(1).split("@")[0]), head: p.split("@")[1] })),
          tree: m[5],
          results,
        });
      }
    }
  }
  return all;
}

/** The newest group marker, or null. It decides, whatever it holds, so one that does not count never leaves an older one standing. */
export const newestGroupMarker = (opts) => groupMarkers(opts).at(-1) ?? null;

// ---- Maintainer statements -------------------------------------------------

/**
 * The maintainer's approval:
 * "Maintainer review (YYYY-MM-DD): approved at head <full sha>".
 * Only a comment's first line counts, exactly, and the sha is all 40
 * characters: a prefix names every commit that shares it.
 */
const MAINTAINER_LINE =
  /^Maintainer review \((\d{4}-\d{2}-\d{2})\): approved at head ([0-9a-f]{40})$/;

/** The maintainer's approval, written. */
export const maintainerLine = (date, sha) => `Maintainer review (${date}): approved at head ${sha}`;

/** `{ date, sha }` of a comment's first line, or null. */
export function maintainerStatement(body) {
  const first = String(body ?? "").split(/\r?\n/)[0].trim();
  const m = first.match(MAINTAINER_LINE);
  return m ? { date: m[1], sha: m[2] } : null;
}

/**
 * Whether a comment holds the maintainer's approval at `head` from one of
 * `people` (logins). With the Apps on, the author must also be a maintainer by
 * user id (identities.mjs). An edited or hidden comment never counts, with the
 * Apps on or off: anyone with write access can edit another person's comment,
 * and GitHub still shows its first author. The maintainer posts a new one
 * instead. `gh pr view` reports an edit as `includesCreatedEdit`, GraphQL as
 * `lastEditedAt` and `editor`.
 */
export function maintainerSaid({ comment, head, people, env = process.env }) {
  const s = maintainerStatement(comment.body);
  if (s?.sha !== head) return false;
  if (comment.isMinimized || edited(comment)) return false;
  if (!people.has(login(comment.author?.login))) return false;
  return appsOn(env) ? isMaintainer(comment.author) : true;
}

/**
 * The maintainer's approval of a design, given before the code exists, on an
 * issue or a plan's PR: "Maintainer design approval (YYYY-MM-DD): <what changes>".
 * merge-when-green.mjs checks who wrote it and where.
 */
const DESIGN_LINE = /^Maintainer design approval \((\d{4}-\d{2}-\d{2})\): (\S.*)$/;

/** `{ date, what }` of a comment's first line, or null. */
export function designStatement(body) {
  const m = String(body ?? "").split(/\r?\n/)[0].trim().match(DESIGN_LINE);
  return m ? { date: m[1], what: m[2] } : null;
}

/**
 * The comments a PR's body names as its design approvals, one line each:
 * "Design approved: https://github.com/malloydata/publisher/issues/<n>#issuecomment-<id>"
 * (or `pull/<n>`), as `{ number, comment }`. A line that starts so and is not
 * exactly that is null, so it never counts; one inside an HTML comment, which a
 * reader does not see, is no line.
 */
export function designApprovalLinks(body) {
  return String(body ?? "")
    .replace(/<!--[\s\S]*?(?:-->|$)/g, "")
    .split(/\r?\n/)
    .filter((l) => /^design approved:/i.test(l.trim()))
    .map((l) => {
      const m = l.trim().match(
        /^Design approved: https:\/\/github\.com\/malloydata\/publisher\/(?:issues|pull)\/(\d+)#issuecomment-(\d+)$/,
      );
      return m ? { number: Number(m[1]), comment: m[2] } : null;
    });
}

// ---- Named exceptions ------------------------------------------------------

// One file per exception, docs/process-decisions/exceptions/<pr>.md, so two
// PRs logging one never conflict; process-decisions.mjs reads every log.
export { exceptionLogged, exceptionPath } from "./process-decisions.mjs";

// ---- Quarantine security review --------------------------------------------

/** The line a security reviewer comments to approve a backstop quarantine. */
export const SECURITY_REVIEW_LINE = "Security-review: approved";

/** Whether a comment body holds the quarantine approval line, exactly, on a line of its own. */
export const approvesQuarantine = (body) =>
  String(body ?? "")
    .split(/\r?\n/)
    .some((line) => line.trim() === SECURITY_REVIEW_LINE);

/**
 * Whether `user` (a REST user) may approve a quarantine: with the Apps on,
 * the reviewer App's bot or a maintainer by id; off, one of `reviewers`.
 */
export function quarantineReviewerTrusted(user, reviewers, env = process.env) {
  if (appsOn(env)) return trustedMarkerAuthor(user);
  return reviewers.includes(user?.login);
}

// ---- The macOS and Windows suite -------------------------------------------

/**
 * The label that shows a PR into main is platform-sensitive:
 * cross-platform-nightly.yml's matcher adds it (scripts/ci/cross-platform-rules.json),
 * or a person does, which asks for the suite too. merge-when-green.mjs runs the
 * matcher itself, so the label never skips the suite at the pinned head.
 */
export const PLATFORM_LABEL = "cross-platform";

/** The macOS and Windows roll-up check, on a flagged PR's head or a release branch's tip. */
export const PLATFORM_CHECK = "Cross Platform Tests / Platform: (macOS, Windows)";

/** Whether a PR's labels (`[{ name }]`) include `name`. */
export const hasLabel = (labels, name) => (labels ?? []).some((l) => l?.name === name);

/** A check run's REST status and conclusion as the `gh pr checks` bucket checksVerdict reads. */
export function bucketOf({ status, conclusion }) {
  if (status !== "completed") return "pending";
  if (conclusion === "success") return "pass";
  if (["failure", "cancelled", "timed_out", "action_required"].includes(conclusion)) return "fail";
  return null; // skipped, neutral, stale: no verdict on this commit
}

/**
 * PLATFORM_CHECK on ONE commit, from its check runs (`{ id, status,
 * conclusion, startedAt }`, REST's), through the shared status logic
 * (checksVerdict: the newest run decides): "pass", "fail", "pending", or
 * "none" when no run gave a verdict. A skipped or neutral run is never a pass,
 * and nothing read here comes from another commit, so a pass at an older head
 * never counts.
 */
export function platformAtHead(runs) {
  const checks = (runs ?? [])
    .map((r) => ({ name: PLATFORM_CHECK, bucket: bucketOf(r), startedAt: r.startedAt ?? "" }))
    .filter((c) => c.bucket !== null);
  if (!checks.length) return "none";
  return checksVerdict(checks, [PLATFORM_CHECK]).state;
}
