#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choose what a release run does, and plan it.
//
//   node scripts/release/release-candidate.mjs --creator <login> --out <dir> --staged <dir> \
//        [--branch release/<major>.<minor>.x --sha <the branch head>]
//
// GH_TOKEN (the workflow's token) reads commit statuses and PR authors;
// RELEASE_TOKEN (the release App's) reads, downloads and deletes drafts, which
// only a token that can write contents sees.
// A release stages everything in a draft GitHub Release before it tags
// (RELEASING.md), so the releases and tags this run finds say where the last
// run stopped. The release workflow runs one release at a time, so this run is
// the only one reading or changing them. Only releases the release App created
// count; any other is left alone. A release tag is finished only when its
// commit carries the release run's own `publisher/release` mark for it
// (record.mjs, finishedTags), never because its GitHub Release is published:
// anyone with push access can publish a draft by hand. In order:
//  1. A draft whose tag does not exist is a staging that never reached its
//     tag. It claimed nothing, so it is deleted. A tag that carries a record,
//     did not finish and has no release left was abandoned, unless part of it
//     is on npm: then its release was deleted by hand, and the run fails.
//  2. A release, draft or published, whose tag carries a record and is not
//     finished was tagged but not finished. Everything it publishes was built,
//     checked and staged before the tag, so it is finished first. Its draft is
//     not trusted: anyone with push access can edit one. The tag's record
//     (record.mjs) gives the commit, the tags and the image digest, and every
//     tarball taken from the release has to match the integrity the record
//     holds. Its plan and notes go to --out (for the notes and PR comments
//     only), its tarballs to --staged. Its commit is on main or a patch
//     branch. With --branch, only a release on that branch is resumed: one
//     of main's is left to main's own runs, which honour main's hold.
//  3. Otherwise the candidate is the newest commit on main since the newest
//     release tag that carries every gate mark (statuses.mjs) from the CI
//     evidence App, and it is planned (next-release.mjs). Its notes count from
//     the last finished release, so the changes of a version that was tagged
//     and abandoned are in them. With --branch, the branch must be protected
//     (missingBranchRules), its head must be --sha and carry the gate marks,
//     the plan counts only the release tags on the branch's own history, and
//     it must be patches of the branch's line (branchProblems); anything
//     else fails the run.
//
// Prints the GitHub Actions outputs: `action` (release, resume or none),
// `sha`, `primary`, `tags`, `publisher_version`, `dist_tag`,
// `latest`, and for a resume `digest` (the staged image) and `draft_id`.

import { execFileSync } from "node:child_process";
import { appendFileSync, mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  downloadAssets,
  INTERNAL_FILES,
  listReleases,
  onNpm,
  RELEASE_BOT,
  shippedOf,
} from "./draft.mjs";
import { forward } from "./forward.mjs";
import {
  isAncestor,
  lastRelease,
  releaseBranchLine,
  releaseRefs,
  releaseTags,
} from "./git.mjs";
import { repo, request } from "./github.mjs";
import {
  nextRelease,
  npmLatest,
  planWithAuthors,
  writePlan,
} from "./next-release.mjs";
import { LINES } from "./paths.mjs";
import {
  checkTarballs,
  finishedTags,
  localRecord,
  unfinishedTags,
  verifyRecord,
} from "./record.mjs";
import { GATES, latestByContext, passed, readStatuses } from "./statuses.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

/**
 * What the last run left: `resume`, the release to finish (the one created
 * first, when there are several), and `stale`, the drafts to delete. Only the
 * release App's releases named for a release tag count. `tagExists` says
 * whether a git tag exists, `firstTagOf` names the first tag of the record a
 * tag carries (null for none), `finished` holds the finished tags, and
 * `mayResume` says whether this run may finish a tagged release.
 */
export function reconcile(
  releases,
  { tagExists, firstTagOf, finished, mayResume = () => true },
) {
  const ours = releases.filter(
    (r) =>
      r.author === RELEASE_BOT &&
      LINES.some((line) => r.tag.startsWith(line.tagPrefix)),
  );
  const stale = ours.filter((r) => r.draft && !tagExists(r.tag));
  const resumable = ours
    .filter(
      (r) =>
        tagExists(r.tag) &&
        firstTagOf(r.tag) === r.tag &&
        !finished.has(r.tag) &&
        mayResume(r.tag),
    )
    .sort((a, b) => a.id - b.id);
  return { resume: resumable[0] ?? null, stale };
}

/**
 * The newest of `shas` (newest first) whose marks pass every gate, or null.
 * `marksOf(sha)` resolves to the latest trusted status per context.
 */
export async function newestPassing(shas, marksOf, gates = GATES) {
  for (const sha of shas) {
    if (passed(await marksOf(sha), gates)) return sha;
  }
  return null;
}

/** A plan's shape for destinations(), from a release's tags alone. */
export function releasesOfTags(tags) {
  const releases = tags.map((tag) => {
    const line = LINES.find((l) => tag.startsWith(l.tagPrefix));
    return { line: line.id, version: tag.slice(line.tagPrefix.length) };
  });
  return { releases, primary: releases[0] ?? null };
}

/**
 * Where a release goes: npm dist-tag, the Publisher version (the image's
 * tags follow from it, forward.mjs), GitHub's latest flag. `tagged` lists
 * every Publisher version tagged. A Publisher release older than one of them,
 * a patch branch's after a newer minor, publishes under `release-<line>`, so
 * its scaffolder and skills, whose own versions are higher, leave `latest`
 * where the newer release put it.
 */
export function destinations(plan, tagged = []) {
  const publisher = plan.releases.find((r) => r.line === "publisher");
  const behind = publisher && !forward(publisher.version, tagged).latest;
  return {
    dist_tag: behind
      ? `release-${publisher.version.split(".").slice(0, 2).join(".")}`
      : "latest",
    publisher_version: publisher?.version ?? "",
    latest: String(plan.primary?.line === "publisher"),
  };
}

/** The rule types a patch branch's rulesets must carry before it releases. */
export const BRANCH_RULES = ["pull_request", "non_fast_forward", "deletion"];

/**
 * Which of BRANCH_RULES the rules in force on a branch lack, from the API's
 * list (`GET /repos/{repo}/rules/branches/{branch}`). Anyone who can push
 * straight to the branch could otherwise choose what a release builds.
 */
export function missingBranchRules(rules) {
  const types = new Set(rules.map((rule) => rule.type));
  return BRANCH_RULES.filter((type) => !types.has(type));
}

/**
 * Why a patch branch's plan may not be released (none: it may). A patch
 * branch releases Publisher, and only patches in its own line.
 */
export function branchProblems(plan, branch) {
  const line = releaseBranchLine(branch);
  const publisher = plan.releases.find((r) => r.line === "publisher");
  const problems = [];
  if (!publisher) {
    problems.push(`${branch} would release no Publisher version`);
  } else if (!publisher.version.startsWith(`${line}.`)) {
    problems.push(`${branch} would release ${publisher.tag}, outside ${line}`);
  }
  for (const r of plan.releases) {
    if (r.level !== "patch") {
      problems.push(`${r.tag} would be a ${r.level}; ${branch} ships patches`);
    }
  }
  return problems;
}

function git(...args) {
  return execFileSync("git", args, { encoding: "utf8" }).trim();
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

const RELEASE_TOKEN = process.env.RELEASE_TOKEN;

function output(values) {
  const lines = Object.entries(values).map(([k, v]) => `${k}=${v}`);
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const creator = option("creator");
  const out = option("out");
  const staged = option("staged");
  // Break-glass: main's newest commit, whatever its gate marks say. The
  // workflow allows it only for a repository admin's dispatch.
  const skipGates = process.argv.includes("--skip-gates");
  const actor = option("actor");
  // A patch branch instead of main. The workflow allows it only for a
  // repository admin's dispatch, and never with --skip-gates.
  const branch = option("branch");
  const named = option("sha");
  const fail = (message) => {
    console.error(`::error title=Release::${message}`);
    process.exit(1);
  };
  if (branch !== undefined) {
    if (!releaseBranchLine(branch) || skipGates || !named) {
      fail(
        `--branch takes release/<major>.<minor>.x and --sha, without --skip-gates; got "${branch}"`,
      );
    }
    const missing = missingBranchRules(
      await request(
        "GET",
        `/repos/${repo()}/rules/branches/${branch}?per_page=100`,
      ),
    );
    if (missing.length) {
      fail(
        `${branch} is not protected: no ruleset gives it ${missing.join(", ")}. Add the release/* ruleset (RELEASING.md) before releasing from it.`,
      );
    }
  }
  const source = branch ?? "main";
  const head = git("rev-parse", `origin/${source}`);
  if (branch !== undefined && head !== named) {
    fail(`${branch}'s head is ${head}, not the --sha ${named} named`);
  }
  const tagged = releaseTags(PUBLISHER_LINE).map((t) => t.version);

  const releases = await listReleases({ token: RELEASE_TOKEN });
  const tags = new Set(git("tag", "--list").split("\n").filter(Boolean));
  const finished = await finishedTags({
    releases,
    marksOf: async (sha) => latestByContext(await readStatuses(sha), creator),
  });
  const { resume, stale } = reconcile(releases, {
    tagExists: (tag) => tags.has(tag),
    firstTagOf: (tag) => localRecord(tag)?.tags[0] ?? null,
    finished,
    mayResume: (tag) => !branch || isAncestor(localRecord(tag).sha, head),
  });

  // A release tagged but not finished is resumed from its GitHub Release. One
  // with no release left was abandoned when nothing of it shipped. When part
  // of it shipped, its release was deleted by hand, and nothing here can
  // finish it: say so, rather than move past a version npm already has.
  const ours = new Set(
    releases.filter((r) => r.author === RELEASE_BOT).map((r) => r.tag),
  );
  for (const tag of unfinishedTags(finished)) {
    const record = localRecord(tag);
    if (record.tags[0] !== tag || ours.has(tag)) continue;
    const shipped = shippedOf(record, { onNpm, imageExists: () => false });
    if (shipped.length) {
      console.error(
        `::error title=Release record::${tag} is tagged, not finished and partly shipped (${shipped.join("; ")}), but its GitHub Release is gone, so it cannot be resumed. A person has to finish it; nothing is released until then.`,
      );
      process.exit(1);
    }
  }

  for (const draft of stale) {
    await request(
      "DELETE",
      `/repos/${repo()}/releases/${draft.id}`,
      undefined,
      { token: RELEASE_TOKEN },
    );
    console.error(
      `deleted the draft for ${draft.tag}: its staging never reached its tag`,
    );
  }

  if (resume) {
    console.error(`${resume.tag} was tagged but not finished; finishing it`);
    const { record, problems } = verifyRecord(resume.tag, releaseRefs());
    const files = record
      ? await downloadAssets(
          resume.id,
          (name) =>
            INTERNAL_FILES.includes(name) ||
            record.tarballs.some((t) => t.file === name),
          { token: RELEASE_TOKEN },
        )
      : new Map();
    if (record) problems.push(...checkTarballs(record, files));
    if (problems.length) {
      for (const problem of problems) {
        console.error(`::error title=Release record::${problem}`);
      }
      console.error(
        `${resume.tag} cannot be finished from its release. If it should not be, run the Release workflow's abandon task with this tag.`,
      );
      process.exit(1);
    }
    mkdirSync(out, { recursive: true });
    mkdirSync(staged, { recursive: true });
    for (const [name, bytes] of files) {
      writeFileSync(
        path.join(INTERNAL_FILES.includes(name) ? out : staged, name),
        bytes,
      );
    }
    output({
      action: "resume",
      sha: record.sha,
      primary: resume.tag,
      tags: record.tags.join(","),
      digest: record.digest,
      draft_id: resume.id,
      ...destinations(releasesOfTags(record.tags), tagged),
    });
  } else {
    const newest = lastRelease(PUBLISHER_LINE, {
      ref: head,
      accept: (tag) => !branch || isAncestor(tag, head),
    });
    if (!newest) throw new Error(`no release tag to count from on ${source}`);
    const shas = git(
      "rev-list",
      "--first-parent",
      "--max-count=200",
      `${newest.base}..${head}`,
    )
      .split("\n")
      .filter(Boolean);
    // A patch branch releases exactly the head an admin named, or nothing.
    const candidate = skipGates
      ? (shas[0] ?? null)
      : await newestPassing(branch ? shas.slice(0, 1) : shas, async (sha) =>
          latestByContext(await readStatuses(sha), creator),
        );
    let plan = null;
    if (!candidate && branch && shas.length) {
      fail(
        `${named.slice(0, 7)}, ${branch}'s head, does not carry a passing ${GATES.join(" and ")}: run Release gates with this branch first`,
      );
    }
    if (!candidate) {
      console.error(
        `No commit on ${source} since ${newest.tag} carries a passing ${GATES.join(" and ")}; nothing to release.`,
      );
    } else {
      plan = await planWithAuthors(
        nextRelease({
          ref: candidate,
          fallbackVersion: npmLatest,
          finished: (tag) => finished.has(tag),
          reachableOnly: Boolean(branch),
        }),
      );
      if (!plan.releases.length) {
        console.error(`${candidate.slice(0, 7)} ships nothing new.`);
        plan = null;
      }
    }
    const problems = plan && branch ? branchProblems(plan, branch) : [];
    if (problems.length) {
      for (const problem of problems) {
        console.error(`::error title=Release::${problem}`);
      }
      process.exit(1);
    }
    if (plan && skipGates) {
      plan.notes = `> [!WARNING]\n> Released without its release gates: a break-glass run started by @${actor}.\n\n${plan.notes ?? ""}`;
    }
    if (plan) {
      writePlan(out, plan);
      output({
        action: "release",
        skipped_gates: skipGates,
        sha: plan.sha,
        primary: plan.primary.tag,
        tags: plan.releases.map((r) => r.tag).join(","),
        digest: "",
        draft_id: "",
        ...destinations(plan, tagged),
      });
    } else {
      output({ action: "none" });
    }
  }
}
