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
//        checks the draft's files against <tag>'s record, removes the files
//        only the release needed, and publishes it
//   node scripts/release/draft.mjs abandon --tag <tag>
//        deletes the release App's drafts for <tag>
//
// GH_TOKEN is the release App's token: only a token that can write contents
// sees drafts.

import { appendFileSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { downloadAsset, repo, request, uploadAsset } from "./github.mjs";
import { integrityOf } from "./publish-npm.mjs";
import { localRecord } from "./record.mjs";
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
    // published, since anyone with push access can add to a draft: the files
    // the release needed go, a tarball must be the one staged, the notes file
    // stays, and anything else goes.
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
      } else if (asset.name !== NOTES_FILE) {
        await request("DELETE", `/repos/${repo()}/releases/assets/${asset.id}`);
        if (!INTERNAL_FILES.includes(asset.name)) {
          console.error(
            `removed ${asset.name}, which the release did not stage`,
          );
        }
      }
    }
    const release = await request("PATCH", `/repos/${repo()}/releases/${id}`, {
      draft: false,
      make_latest: option("latest") === "true" ? "true" : "false",
    });
    console.log(`published ${release.tag_name}`);
  } else if (command === "abandon") {
    const tag = option("tag");
    const drafts = (await listReleases()).filter(
      (r) => r.draft && r.tag === tag && r.author === RELEASE_BOT,
    );
    if (!drafts.length) {
      console.error(
        `${tag} has no draft release to abandon (it is published, or was never staged)`,
      );
      process.exit(1);
    }
    for (const draft of drafts) {
      await request("DELETE", `/repos/${repo()}/releases/${draft.id}`);
    }
    console.log(
      `${tag} abandoned; the next release moves past it and lists its changes`,
    );
  } else {
    console.error(`draft: unknown command "${command}"`);
    process.exit(1);
  }
}
