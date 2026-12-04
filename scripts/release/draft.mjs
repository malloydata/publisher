#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A release's draft GitHub Release, always by its id: a tag name can name a
// draft and a published release at once, or two drafts, so nothing here looks
// one up by tag.
//
//   node scripts/release/draft.mjs create --tag <tag> --sha <commit> --body <file> <asset>...
//        creates the draft with its assets; prints draft_id=<id>
//   node scripts/release/draft.mjs publish --id <id> --tag <tag> --latest true|false
//        checks the draft's files against <tag>'s record, removes any file the
//        release did not stage, and publishes it at the record's tag and commit
//   node scripts/release/draft.mjs clean --tag <tag>
//        removes the files only the release needed (its plan), once the
//        release is marked finished: a run that resumes it reads them
//   node scripts/release/draft.mjs abandon --tag <tag> --creator <evidence App>
//        gives up on the unfinished release <tag> names: deletes the release
//        App's releases for it, refused once the release finished or once any
//        of it shipped (a version on npm, or the image's version tag)
//
// GH_TOKEN is the release App's token: only a token that can write contents
// sees drafts. `abandon` reads commit statuses too, so it takes the release
// App's token as RELEASE_TOKEN and the workflow's own as GH_TOKEN.

import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { downloadAsset, repo, request, uploadAsset } from "./github.mjs";
import { integrityOf } from "./publish-npm.mjs";
import { LINES } from "./paths.mjs";
import { finishedTags, localRecord } from "./record.mjs";
import { latestByContext, readStatuses } from "./statuses.mjs";
import { NOTES_FILE } from "./release-body.mjs";

/** The files a draft holds for the run that publishes it, and not for users. */
export const INTERNAL_FILES = ["plan.json", "notes.md"];

/** The release App's account, the only author whose drafts a release resumes. */
export const RELEASE_BOT = "malloy-publisher-release[bot]";

/** Every GitHub Release, drafts included: id, tag, draft and author. */
export async function listReleases(options = {}) {
  const releases = [];
  for (let page = 1; ; page++) {
    const batch = await request(
      "GET",
      `/repos/${repo()}/releases?per_page=100&page=${page}`,
      undefined,
      options,
    );
    for (const r of batch) {
      releases.push({
        id: r.id,
        tag: r.tag_name,
        draft: r.draft,
        author: r.author?.login ?? null,
      });
    }
    if (batch.length < 100) return releases;
  }
}

/** A release's assets: name → bytes, for the names `wanted` accepts. */
export async function downloadAssets(id, wanted, options = {}) {
  const assets = await request(
    "GET",
    `/repos/${repo()}/releases/${id}/assets?per_page=100`,
    undefined,
    options,
  );
  const files = new Map();
  for (const asset of assets) {
    if (wanted(asset.name)) {
      files.set(asset.name, await downloadAsset(asset.id, options));
    }
  }
  return files;
}

/**
 * What of a release's record already shipped, as sentences: each version on
 * npm, and the Publisher image's version tag. `onNpm(name, version)` and
 * `imageExists(tag)` ask the registries.
 */
export function shippedOf(record, { onNpm, imageExists }) {
  const shipped = [];
  for (const tag of record.tags) {
    const line = LINES.find((l) => tag.startsWith(l.tagPrefix));
    const version = tag.slice(line.tagPrefix.length);
    for (const name of line.packages) {
      if (onNpm(name, version)) shipped.push(`${name}@${version} is on npm`);
    }
    if (line.id === "publisher" && imageExists(version)) {
      shipped.push(`the image's ${version} tag exists`);
    }
  }
  return shipped;
}

/** Whether npm has `name@version`; any answer but E404 is an error. */
export function onNpm(name, version) {
  try {
    execFileSync("npm", ["view", `${name}@${version}`, "version"], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    });
    return true;
  } catch (error) {
    if (String(error.stderr).includes("E404")) return false;
    throw new Error(
      `could not ask npm about ${name}@${version}: ${error.stderr}`,
    );
  }
}

function imageExists(version) {
  try {
    execFileSync(
      "scripts/release/image-exists.sh",
      [`${process.env.DOCKER_IMAGE}:${version}`],
      { stdio: ["ignore", "ignore", "inherit"] },
    );
    return true;
  } catch (error) {
    if (error.status === 1) return false;
    throw error;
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
  if (command === "create") {
    const tag = option("tag");
    const release = await request("POST", `/repos/${repo()}/releases`, {
      tag_name: tag,
      target_commitish: option("sha"),
      name: tag,
      body: readFileSync(option("body"), "utf8"),
      draft: true,
    });
    const valued = new Set(["--tag", "--sha", "--body"]);
    const args = process.argv.slice(3);
    const assets = args.filter(
      (arg, i) => !arg.startsWith("--") && !valued.has(args[i - 1]),
    );
    for (const file of assets) {
      await uploadAsset(release.id, path.basename(file), readFileSync(file));
      console.error(`attached ${path.basename(file)}`);
    }
    output({ draft_id: release.id });
  } else if (command === "publish") {
    // The draft's files are checked against the release's record before it is
    // published, since anyone with push access can add to a draft: a tarball
    // must be the one staged, the notes file and the files the release needs
    // stay, and anything else goes. The tag and commit come from the record,
    // so an edited draft cannot publish another tag or commit.
    const id = option("id");
    const record = localRecord(option("tag"));
    if (!record) {
      console.error(`${option("tag")} carries no release record`);
      process.exit(1);
    }
    const assets = await request(
      "GET",
      `/repos/${repo()}/releases/${id}/assets?per_page=100`,
    );
    for (const asset of assets) {
      const staged = record.tarballs.find((t) => t.file === asset.name);
      if (staged) {
        const bytes = await downloadAsset(asset.id);
        if (integrityOf(bytes) !== staged.integrity) {
          console.error(
            `${asset.name} on the draft is not the tarball that was staged; nothing is published`,
          );
          process.exit(1);
        }
      } else if (
        asset.name !== NOTES_FILE &&
        !INTERNAL_FILES.includes(asset.name)
      ) {
        await request("DELETE", `/repos/${repo()}/releases/assets/${asset.id}`);
        console.error(`removed ${asset.name}, which the release did not stage`);
      }
    }
    const release = await request("PATCH", `/repos/${repo()}/releases/${id}`, {
      tag_name: option("tag"),
      target_commitish: record.sha,
      draft: false,
      make_latest: option("latest") === "true" ? "true" : "false",
    });
    console.log(`published ${release.tag_name}`);
  } else if (command === "clean") {
    const tag = option("tag");
    const ours = (await listReleases()).filter(
      (r) => r.tag === tag && r.author === RELEASE_BOT && !r.draft,
    );
    for (const release of ours) {
      const assets = await request(
        "GET",
        `/repos/${repo()}/releases/${release.id}/assets?per_page=100`,
      );
      for (const asset of assets) {
        if (INTERNAL_FILES.includes(asset.name)) {
          await request(
            "DELETE",
            `/repos/${repo()}/releases/assets/${asset.id}`,
          );
          console.error(`removed ${asset.name} from ${tag}`);
        }
      }
    }
  } else if (command === "abandon") {
    const tag = option("tag");
    const token = { token: process.env.RELEASE_TOKEN };
    const refuse = (why) => {
      console.error(`${tag} is not abandoned: ${why}`);
      process.exit(1);
    };
    const record = localRecord(tag);
    if (!record) refuse("it carries no release record");
    const releases = await listReleases(token);
    const finished = await finishedTags({
      releases,
      marksOf: async (sha) =>
        latestByContext(await readStatuses(sha), option("creator")),
    });
    if (finished.has(tag)) refuse("its release finished");
    const shipped = shippedOf(record, { onNpm, imageExists });
    if (shipped.length) {
      refuse(
        `part of it shipped (${shipped.join("; ")}). Finish it instead: the next release run, or Re-run failed jobs, does.`,
      );
    }
    const ours = releases.filter(
      (r) => r.tag === tag && r.author === RELEASE_BOT,
    );
    if (!ours.length) refuse("the release App made no release for it");
    for (const release of ours) {
      await request(
        "DELETE",
        `/repos/${repo()}/releases/${release.id}`,
        undefined,
        token,
      );
    }
    console.log(
      `${tag} abandoned; the next release moves past it and lists its changes`,
    );
  } else {
    console.error(`draft: unknown command "${command}"`);
    process.exit(1);
  }
}
