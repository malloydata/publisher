#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Choose what a release run does, and plan it.
//
//   node scripts/release/release-candidate.mjs --creator <login> --out <dir> --staged <dir> \
//        [--skip-gates] [--version <x.y.z>] [--commit <sha>] [--actor <login>]
//
// --commit is a repository admin's choice of the commit to release, in place
// of the newest one whose marks pass: a patch's ledger names the commit its
// gates passed on, so main may move on during the patch's window. It must be
// on main's first-parent line since the last release and carry every gate
// mark, and it is refused otherwise (chooseCandidate). With --skip-gates the
// marks are not required. The notes count only up to that commit.
//
// The one commit off main it takes is an older line's, when main holds an entry
// for the --version given: older-line.mjs has every condition. Without that
// entry nothing here differs.
//
// --version is a repository admin's choice of the Publisher version, in place
// of the one the changes compute (overrideProblems checks it). It never
// renumbers a release already tagged: a resumed release keeps the version its
// record holds, and a --version that differs from it fails the run.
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
//     only), its tarballs to --staged.
//  3. Otherwise the candidate is the newest commit on main since the newest
//     release tag that carries every gate mark (statuses.mjs) from the CI
//     evidence App, and it is planned (next-release.mjs). Its notes count from
//     the last finished release, so the changes of a version that was tagged
//     and abandoned are in them.
//
// Prints the GitHub Actions outputs: `action` (release, resume or none),
// `sha`, `primary`, `tags`, `publisher_version`, `dist_tag`, `latest`,
// `computed_version` (the version an override replaced, or empty), `older_line`
// (true for an older line's release), `head` (the branch it is on), and for a
// resume `digest` (the staged image) and `draft_id`.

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
import { lastRelease, releaseTags } from "./git.mjs";
import { repo, request } from "./github.mjs";
import {
  nextRelease,
  npmLatest,
  overrideProblems,
  planWithAuthors,
  writePlan,
} from "./next-release.mjs";
import {
  distTagOf,
  olderLineEntry,
  olderLineFacts,
  releaseProblems,
} from "./older-line.mjs";
import { LINES } from "./paths.mjs";
import {
  checkTarballs,
  finishedTags,
  localRecord,
  unfinishedTags,
  verifyRecord,
} from "./record.mjs";
import { GATES, latestByContext, passed, readStatuses } from "./statuses.mjs";
import { ghOut, macTestsOfGate, NOT_PASSED } from "./unavailable-macs.mjs";

const PUBLISHER_LINE = LINES.find((line) => line.id === "publisher");

/**
 * What the last run left: `resume`, the release to finish (the one created
 * first, when there are several), and `stale`, the drafts to delete. Only the
 * release App's releases named for a release tag count. `tagExists` says
 * whether a git tag exists, `firstTagOf` names the first tag of the record a
 * tag carries (null for none), and `finished` holds the finished tags.
 */
export function reconcile(releases, { tagExists, firstTagOf, finished }) {
  const ours = releases.filter(
    (r) =>
      r.author === RELEASE_BOT &&
      LINES.some((line) => r.tag.startsWith(line.tagPrefix)),
  );
  const stale = ours.filter((r) => r.draft && !tagExists(r.tag));
  const resumable = ours
    .filter(
      (r) =>
        tagExists(r.tag) && firstTagOf(r.tag) === r.tag && !finished.has(r.tag),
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

/**
 * The commit a run releases. With `commit` (an admin's choice, a full or
 * abbreviated sha), exactly that commit: it has to be one of `shas` (main's
 * first-parent line since the last release) and, unless `skipGates`, carry
 * every gate mark. Otherwise the newest of `shas` under the usual rules.
 * Throws a message naming the problem, so the run fails rather than
 * releasing something else.
 */
export async function chooseCandidate({
  shas,
  marksOf,
  commit = null,
  skipGates = false,
  gates = GATES,
}) {
  if (!commit) {
    return skipGates ? (shas[0] ?? null) : newestPassing(shas, marksOf, gates);
  }
  if (!/^[0-9a-f]{7,40}$/i.test(commit)) {
    throw new Error(`commit "${commit}" is not a git sha`);
  }
  const matches = shas.filter((s) => s.startsWith(commit.toLowerCase()));
  if (matches.length > 1) {
    throw new Error(`commit ${commit} is ambiguous; give the full sha`);
  }
  const sha = matches[0];
  if (!sha) {
    throw new Error(
      `commit ${commit} is not on main's first-parent line since the last release`,
    );
  }
  if (!skipGates && !passed(await marksOf(sha), gates)) {
    throw new Error(
      `commit ${commit} does not carry a passing ${gates.join(", ")}; gate it with release-gates.yml first`,
    );
  }
  return sha;
}

/**
 * The Mac jobs that have not passed now on what a commit's platform mark
 * tested, with their run's link, or null. They hold nothing. When GitHub
 * cannot be read, what the mark said when it was written.
 */
export function macsNote(latest, gh = ghOut) {
  const mark = latest.get("publisher/cross-platform");
  try {
    const run = /\/actions\/runs\/(\d+)/.exec(mark?.target_url ?? "")?.[1];
    if (!run) throw new Error("the mark names no run");
    const { note, url } = macTestsOfGate({ gh, run, repo: repo() });
    return note ? `${note}${url ? ` (${url})` : ""}` : null;
  } catch (error) {
    const said = mark?.description ?? "";
    const at = said.indexOf(NOT_PASSED);
    const then = at === -1 ? "" : `; when marked: ${said.slice(at)}`;
    return `Macs not read (${String(error.message).split("\n")[0]})${then}`;
  }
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
 * tags follow from it, forward.mjs), GitHub's latest flag. An older line's
 * release (`olderLine`, the line) takes a dist-tag of its own and no latest.
 */
export function destinations(plan, olderLine = null) {
  const publisher = plan.releases.find((r) => r.line === "publisher");
  return {
    dist_tag: olderLine ? distTagOf(olderLine) : "latest",
    publisher_version: publisher?.version ?? "",
    latest: String(!olderLine && plan.primary?.line === "publisher"),
  };
}

/**
 * Why a resumed release cannot satisfy a dispatch's chosen `version`, or null.
 * The resumed release's Publisher version is the one its record's tags claim;
 * it is never recomputed, so a different choice cannot apply.
 */
export function resumeConflict(tags, version) {
  if (!version) return null;
  const { releases } = releasesOfTags(tags);
  const resumed = releases.find((r) => r.line === "publisher")?.version;
  if (resumed === version) return null;
  return `${tags[0]} is tagged and not finished${resumed ? ` as Publisher ${resumed}` : ""}; it is finished at that version before any other is released, so version ${version} cannot be used now`;
}

/** The job summary's lines for a release's version. */
export function versionSummary({ action, primary, override }) {
  const lines = [
    `### Release: ${action === "resume" ? "resuming " : ""}${primary}`,
    "",
  ];
  if (override) {
    lines.push(
      `The Publisher version was overridden: computed **${override.computed}**, released as **${override.version}**.`,
      "",
    );
  }
  return lines.join("\n");
}

function summarize(text) {
  if (process.env.GITHUB_STEP_SUMMARY) {
    appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${text}\n`);
  }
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
  const version = option("version") || null;
  const commit = option("commit") || null;
  let headRef = "origin/main";

  const releases = await listReleases({ token: RELEASE_TOKEN });
  const tags = new Set(git("tag", "--list").split("\n").filter(Boolean));
  const finished = await finishedTags({
    releases,
    marksOf: async (sha) => latestByContext(await readStatuses(sha), creator),
  });
  let { resume, stale } = reconcile(releases, {
    tagExists: (tag) => tags.has(tag),
    firstTagOf: (tag) => localRecord(tag)?.tags[0] ?? null,
    finished,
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

  // A chosen version is checked before this run changes anything. A resumed
  // release keeps the version its record holds. A named commit cannot apply to
  // a resume either: the record's commit is the one finished.
  if (commit && resume) {
    const recorded = localRecord(resume.tag)?.sha ?? "";
    if (!recorded.startsWith(commit.toLowerCase())) {
      console.error(
        `::error title=Release commit::${resume.tag} is tagged and not finished at ${recorded.slice(0, 7)}; it is finished before any other is released, so commit ${commit} cannot be used now`,
      );
      process.exit(1);
    }
  }
  const older = version ? olderLineEntry(version) : null;
  if (older) {
    const tag = `v${older.version}`;
    const marks = latestByContext(await readStatuses(older.commit), creator);
    const facts = await olderLineFacts(older);
    // finishedTags counts a tag older than main's newest release as finished,
    // so whether this one is comes from its own record and mark.
    const tagged = localRecord(tag);
    const done = marks.get("publisher/release");
    const finishing =
      tagged && !(done?.state === "success" && done.description === tag)
        ? releases.find((r) => r.author === RELEASE_BOT && r.tag === tag)
        : null;
    const problems = releaseProblems(older, {
      commit,
      permission: (
        await request(
          "GET",
          `/repos/${repo()}/collaborators/${actor}/permission`,
        )
      ).permission,
      skipGates,
      marks,
      facts,
      releases: releases.filter((r) => !stale.includes(r)).map((r) => r.tag),
      onNpm,
      resuming: Boolean(finishing),
    });
    if (finishing && tagged.sha !== older.commit) {
      problems.push(`${tag} is tagged on ${tagged.sha}, not ${older.commit}`);
    }
    if (resume && resume.tag !== tag) {
      problems.push(
        `${resume.tag} is tagged and not finished; it is finished first`,
      );
    }
    if (problems.length) {
      for (const problem of problems) {
        console.error(`::error title=Older line::${problem}`);
      }
      process.exit(1);
    }
    resume = finishing ?? null;
    headRef = `origin/release/${older.line}`;
  } else if (version) {
    const problems = resume
      ? [resumeConflict(localRecord(resume.tag)?.tags ?? [resume.tag], version)]
      : overrideProblems({
          version,
          permission: (
            await request(
              "GET",
              `/repos/${repo()}/collaborators/${actor}/permission`,
            )
          ).permission,
          latest: Object.fromEntries(
            PUBLISHER_LINE.packages.map((name) => [name, npmLatest(name)]),
          ),
          onNpm,
          tags: releaseTags(PUBLISHER_LINE).map((t) => t.version),
          releases: releases.map((r) => r.tag),
        });
    const found = problems.filter(Boolean);
    if (found.length) {
      for (const problem of found) {
        console.error(`::error title=Release version::${problem}`);
      }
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

  const head = git("rev-parse", headRef);
  const line = older?.line ?? null;
  const from = { older_line: Boolean(older), head: headRef };
  if (resume) {
    console.error(`${resume.tag} was tagged but not finished; finishing it`);
    const { record, problems } = verifyRecord(resume.tag, head);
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
    summarize(
      versionSummary({
        action: "resume",
        primary: resume.tag,
        override: record.override,
      }),
    );
    output({
      action: "resume",
      sha: record.sha,
      primary: resume.tag,
      tags: record.tags.join(","),
      digest: record.digest,
      draft_id: resume.id,
      computed_version: record.override?.computed ?? "",
      ...destinations(releasesOfTags(record.tags), line),
      ...from,
    });
  } else {
    const newest = lastRelease(PUBLISHER_LINE, { ref: head });
    if (!newest) throw new Error("no release tag to count from on main");
    const shas = git(
      "rev-list",
      "--first-parent",
      "--max-count=200",
      `${newest.base}..${head}`,
    )
      .split("\n")
      .filter(Boolean);
    const marksOf = async (sha) =>
      latestByContext(await readStatuses(sha), creator);
    const candidate = older
      ? older.commit
      : await chooseCandidate({
          shas,
          commit,
          skipGates,
          marksOf,
        }).catch((err) => {
          console.error(`::error title=Release commit::${err.message}`);
          process.exit(1);
        });
    const macs =
      candidate && !skipGates ? macsNote(await marksOf(candidate)) : null;
    if (macs) {
      console.error(
        `::warning title=Release commit::${candidate.slice(0, 7)}: ${macs}. They hold nothing; watch them and fix what fails.`,
      );
    }
    let plan = null;
    if (!candidate) {
      console.error(
        `No commit on main since ${newest.tag} carries a passing ${GATES.join(", ")}; nothing to release.`,
      );
    } else {
      plan = await planWithAuthors(
        nextRelease({
          ref: candidate,
          fallbackVersion: npmLatest,
          finished: (tag) => finished.has(tag),
          ...(older ? { olderLine: version } : { version }),
        }),
      );
      if (!plan.releases.length) {
        console.error(`${candidate.slice(0, 7)} ships nothing new.`);
        plan = null;
      }
    }
    if (plan && skipGates) {
      plan.notes = `> [!WARNING]\n> Released without its release gates: a break-glass run started by @${actor}.\n\n${plan.notes ?? ""}`;
    }
    if (plan) {
      writePlan(out, plan);
      summarize(
        versionSummary({
          action: "release",
          primary: plan.primary.tag,
          override: plan.override,
        }),
      );
      output({
        action: "release",
        skipped_gates: skipGates,
        sha: plan.sha,
        primary: plan.primary.tag,
        tags: plan.releases.map((r) => r.tag).join(","),
        digest: "",
        draft_id: "",
        computed_version: plan.override?.computed ?? "",
        ...destinations(plan, line),
        ...from,
      });
    } else if (commit) {
      console.error(
        `::error title=Release commit::commit ${commit} was asked for, and it ships nothing new`,
      );
      process.exit(1);
    } else if (version) {
      console.error(
        `::error title=Release version::version ${version} was asked for, and there is nothing to release`,
      );
      process.exit(1);
    } else {
      output({ action: "none" });
    }
  }
}
