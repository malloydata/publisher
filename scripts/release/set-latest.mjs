#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Point the latest names at a finished release: back, after a bad one, or
// forward again.
//
//   node scripts/release/set-latest.mjs plan --tag <tag> --creator <evidence App>
//        checks <tag> may take the latest names and prints what moves (GitHub
//        Actions outputs)
//   node scripts/release/set-latest.mjs github --tag v<version>
//        marks <tag>'s GitHub Release as the latest (GH_TOKEN: the release App's)
//
// <tag> is a Publisher release, v<version>: sdk, app, server and cli's npm
// `latest`, the scaffolder's `latest` (the version the release's record lists;
// for a release from before records, its newest version pinning that server),
// the image's `latest` and `0.N` tags and GitHub's latest release all move to
// it. Or it is a skills version, @malloy-publisher/skills@<version>: only
// skills' npm `latest` moves.
//
// It is refused while a release is tagged but not finished: the run that
// finishes it would move the Docker and GitHub names forward again. And for a
// line with no release tag yet, whose next version is counted from npm's
// `latest` (next-release.mjs), which this would move.
//
// GH_TOKEN is the workflow's token, for commit statuses; RELEASE_TOKEN is the
// release App's, the only one that sees drafts.

import { execFileSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { listReleases } from "./draft.mjs";
import { lastRelease } from "./git.mjs";
import { repo, request } from "./github.mjs";
import { LINES, PUBLISHER_GROUP, SCAFFOLDER, SKILLS } from "./paths.mjs";
import { compareVersions } from "./plan.mjs";
import { reconcile } from "./release-candidate.mjs";
import { finishedTags, localRecord } from "./record.mjs";
import { latestByContext, readStatuses } from "./statuses.mjs";

const STABLE = /^\d+\.\d+\.\d+$/;

/**
 * What moves for `tag`, or `{ refused }` saying why nothing may. `finished`
 * holds the finished release tags; `unfinished` names a release tagged but not
 * finished (null for none); `tagExists(tag)` says whether a git tag exists;
 * `lineTagged(line)` says whether a line has a release tag; `onNpm(name,
 * version)` says whether npm has that version; `latestOf(name)` is the
 * package's npm `latest`; `recordTags` lists the tags in `tag`'s release
 * record (null when it has none); `scaffolderVersions` maps each scaffolder
 * version to the server version its `publisherServer` field names, which only
 * releases from before records carry.
 */
export function setLatestPlan(
  tag,
  {
    finished,
    unfinished,
    tagExists,
    lineTagged,
    onNpm,
    latestOf,
    recordTags = null,
    scaffolderVersions = {},
  },
) {
  const refuse = (why) => ({ refused: `${tag} cannot take latest: ${why}` });
  const publisher = /^v(\d+\.\d+\.\d+)$/.exec(tag);
  const skills = tag.startsWith(`${SKILLS}@`)
    ? tag.slice(SKILLS.length + 1)
    : null;
  if (!publisher && !(skills && STABLE.test(skills))) {
    return refuse(
      `name a Publisher release (v0.19.4) or a skills version (${SKILLS}@0.1.66)`,
    );
  }
  if (unfinished) {
    return refuse(
      `${unfinished} is tagged but not finished. Finish it (the next release run, or Re-run failed jobs), or abandon it, first`,
    );
  }
  const line = LINES.find((l) => l.id === (publisher ? "publisher" : "skills"));
  if (!lineTagged(line)) {
    return refuse(
      `${line.packages[0]} has no release tag yet, so its next version is counted from npm's latest`,
    );
  }
  const version = publisher ? publisher[1] : skills;
  // A release tag must have finished. A skills version from before the move
  // to tag releases has no tag; npm having it, checked below, is what counts.
  if ((publisher || tagExists(tag)) && !finished.has(tag)) {
    return refuse("it is not a finished release");
  }

  const npm = [];
  const warnings = [];
  for (const name of publisher ? PUBLISHER_GROUP : [SKILLS]) {
    if (!onNpm(name, version))
      return refuse(`npm does not have ${name}@${version}`);
    npm.push({ name, version });
  }
  const recordedScaffolder = recordTags?.find((t) =>
    t.startsWith(`${SCAFFOLDER}@`),
  );
  if (publisher && recordedScaffolder) {
    npm.push({
      name: SCAFFOLDER,
      version: recordedScaffolder.slice(SCAFFOLDER.length + 1),
    });
  } else if (publisher) {
    const pinned = Object.entries(scaffolderVersions)
      .filter(([v, server]) => STABLE.test(v) && server === version)
      .map(([v]) => v)
      .sort(compareVersions);
    if (pinned.length) {
      npm.push({ name: SCAFFOLDER, version: pinned[pinned.length - 1] });
    } else {
      warnings.push(
        `no ${SCAFFOLDER} version pins server ${version}, so the scaffolder's latest stays`,
      );
    }
  }
  const current = latestOf(npm[0].name);
  return {
    npm,
    warnings,
    // Moving back: the release that follows would ship the same code again.
    older: compareVersions(version, current) < 0,
    docker: publisher
      ? { version, tags: ["latest", version.split(".").slice(0, 2).join(".")] }
      : null,
    github: publisher ? tag : null,
  };
}

function npmView(spec, field) {
  try {
    return execFileSync("npm", ["view", spec, field, "--json"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
  } catch (error) {
    if (String(error.stderr).includes("E404")) return "";
    throw new Error(`could not ask npm about ${spec}: ${error.stderr}`);
  }
}

function option(name) {
  const index = process.argv.indexOf(`--${name}`);
  return index === -1 ? undefined : process.argv[index + 1];
}

function output(values) {
  const lines = Object.entries(values).map(([k, v]) => `${k}=${v}`);
  console.log(lines.join("\n"));
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `${lines.join("\n")}\n`);
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const command = process.argv[2];
  const tag = option("tag");
  if (command === "plan") {
    const git = (...args) =>
      execFileSync("git", args, { encoding: "utf8" }).trim();
    const releases = await listReleases({ token: process.env.RELEASE_TOKEN });
    const creator = option("creator");
    const finished = await finishedTags({
      releases,
      marksOf: async (sha) => latestByContext(await readStatuses(sha), creator),
    });
    const tags = new Set(git("tag", "--list").split("\n").filter(Boolean));
    const { resume } = reconcile(releases, {
      tagExists: (t) => tags.has(t),
      firstTagOf: (t) => localRecord(t)?.tags[0] ?? null,
      finished,
    });
    // A release's record names the scaffolder released with it. A release from
    // before records has none, and its scaffolder is found by the server its
    // package.json's publisherServer names.
    const recordTags = localRecord(tag)?.tags ?? null;
    let versions = {};
    if (!recordTags) {
      const registry = await fetch(
        `https://registry.npmjs.org/${SCAFFOLDER.replaceAll("/", "%2f")}`,
      );
      if (!registry.ok) {
        throw new Error(
          `could not read ${SCAFFOLDER} from npm: ${registry.status}`,
        );
      }
      ({ versions } = await registry.json());
    }
    const plan = setLatestPlan(tag, {
      finished,
      unfinished: resume?.tag ?? null,
      tagExists: (t) => tags.has(t),
      lineTagged: (line) => lastRelease(line, { ref: "origin/main" }) !== null,
      onNpm: (name, version) => npmView(`${name}@${version}`, "version") !== "",
      latestOf: (name) => JSON.parse(npmView(name, "dist-tags.latest")),
      recordTags,
      scaffolderVersions: Object.fromEntries(
        Object.entries(versions).map(([v, meta]) => [v, meta.publisherServer]),
      ),
    });
    if (plan.refused) {
      console.error(`::error title=Set latest::${plan.refused}`);
      process.exit(1);
    }
    for (const warning of plan.warnings) {
      console.error(`::warning title=Set latest::${warning}`);
    }
    output({
      npm: plan.npm.map(({ name, version }) => `${name}@${version}`).join(" "),
      older: plan.older,
      docker_version: plan.docker?.version ?? "",
      docker_tags: plan.docker?.tags.join(" ") ?? "",
      // The image a release made is named by its record; an older one by its
      // version tag, which the workflow resolves.
      docker_digest: (plan.docker && localRecord(tag)?.digest) || "",
      github: plan.github ?? "",
    });
  } else if (command === "github") {
    const release = await request(
      "GET",
      `/repos/${repo()}/releases/tags/${encodeURIComponent(tag)}`,
    );
    if (release.draft) {
      console.error(`${tag}'s GitHub Release is a draft`);
      process.exit(1);
    }
    await request("PATCH", `/repos/${repo()}/releases/${release.id}`, {
      make_latest: "true",
    });
    console.log(`${tag} is GitHub's latest release`);
  } else {
    console.error(`set-latest: unknown command "${command}"`);
    process.exit(1);
  }
}
