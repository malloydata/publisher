// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it as bunIt } from "bun:test";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { integrityOf } from "./publish-npm.mjs";
import {
  checkDltDigest,
  checkTarballs,
  finishedTags,
  formatRecord,
  overrideOf,
  parseRecord,
  unfinishedTags,
  verifyRecord,
} from "./record.mjs";

// verifyRecord's tests run real git commands. On a Windows runner a git start
// costs far more and varies widely: next-release.spec.ts, built the same way,
// had a test take 1 s to 7.6 s across one day's Windows gate runs and fail at
// bun's 5 s default. Same limit as there, for this file's tests and that hook.
const GIT_MS = 30_000;
const it = (name: string, fn: () => unknown) => bunIt(name, fn, GIT_MS);

const SHA = "0123456789abcdef0123456789abcdef01234567";
const server = Buffer.from("server tarball");

const record = {
  sha: SHA,
  tags: ["v0.19.5", "@malloy-publisher/create-malloy-package@0.0.90"],
  tarballs: [
    {
      file: "malloy-publisher-server-0.19.5.tgz",
      integrity: integrityOf(server),
    },
  ],
  digest: `sha256:${"a".repeat(64)}`,
  dltDigest: "",
  override: null,
};

describe("the release record", () => {
  it("reads back what it wrote", () => {
    expect(parseRecord(formatRecord(record))).toEqual(record);
  });

  it("carries an admin's version override, and reads it back", () => {
    const overridden = {
      ...record,
      override: overrideOf(record.tags, "0.20.0"),
    };
    expect(overridden.override).toEqual({
      computed: "0.20.0",
      version: "0.19.5",
    });
    expect(formatRecord(overridden)).toContain("override 0.20.0 0.19.5");
    expect(parseRecord(formatRecord(overridden))).toEqual(overridden);
    expect(parseRecord(formatRecord(record))?.override).toBeNull();
    expect(overrideOf(record.tags, "")).toBeNull();
  });

  it("carries the -dlt image's digest on its own line, and reads it back", () => {
    const dlt = { ...record, dltDigest: `sha256:${"b".repeat(64)}` };
    expect(formatRecord(dlt)).toContain(`\nimage-dlt ${dlt.dltDigest}\n`);
    expect(parseRecord(formatRecord(dlt))).toEqual(dlt);
    expect(parseRecord(formatRecord(dlt))?.digest).toBe(record.digest);
  });

  it("reads a record from before the -dlt image as having none", () => {
    expect(formatRecord(record)).not.toContain("image-dlt");
    const old = `Publisher release record\n\ncommit ${SHA}\ntag v0.19.5\nimage ${record.digest}\n`;
    expect(parseRecord(old)?.dltDigest).toBe("");
    expect(parseRecord(old)?.digest).toBe(record.digest);
  });

  it("is not read from a message that is not one", () => {
    expect(parseRecord("v0.19.5")).toBeNull();
    expect(parseRecord("Publisher release record\n\ncommit main\n")).toBeNull();
  });

  it("passes the staged tarballs and refuses a missing or different one", () => {
    const name = record.tarballs[0].file;
    expect(checkTarballs(record, new Map([[name, server]]))).toEqual([]);
    expect(checkTarballs(record, new Map())).toEqual([
      `${name} is not in the draft`,
    ]);
    expect(
      checkTarballs(record, new Map([[name, Buffer.from("swapped")]])),
    ).toEqual([`${name} in the draft is not the tarball that was staged`]);
  });
});

describe("verifyRecord", () => {
  let dir: string;
  const git = (...args: string[]) =>
    execFileSync("git", args, {
      cwd: dir,
      encoding: "utf8",
      env: {
        ...process.env,
        GIT_AUTHOR_NAME: "a",
        GIT_AUTHOR_EMAIL: "a@example.com",
        GIT_COMMITTER_NAME: "a",
        GIT_COMMITTER_EMAIL: "a@example.com",
      },
    }).trim();
  const commit = (text: string) => {
    writeFileSync(path.join(dir, "a.txt"), text);
    git("add", "-A");
    git("commit", "-q", "-m", text);
    return git("rev-parse", "HEAD");
  };
  const annotate = (tag: string, sha: string, message: string) =>
    git("tag", "-a", tag, sha, "-m", message);

  let released: string;
  beforeAll(() => {
    dir = mkdtempSync(path.join(tmpdir(), "record-"));
    git("init", "-q", "-b", "main");
    released = commit("one");
    const message = formatRecord({
      sha: released,
      tags: ["v0.19.5", "@malloy-publisher/skills@0.2.0"],
      tarballs: [],
    });
    annotate("v0.19.5", released, message);
    annotate("@malloy-publisher/skills@0.2.0", released, message);
    commit("two");
  }, GIT_MS);
  afterAll(() => rmSync(dir, { recursive: true, force: true }));

  it("passes a release whose tags carry its record on a commit on main", () => {
    const { record, problems } = verifyRecord("v0.19.5", "main", dir);
    expect(problems).toEqual([]);
    expect(record?.sha).toBe(released);
  });

  it("refuses a lightweight tag, which no release made", () => {
    git("tag", "v0.19.6", released);
    expect(verifyRecord("v0.19.6", "main", dir).problems).toEqual([
      "v0.19.6 carries no release record",
    ]);
  });

  it("refuses a record whose commit is not on main", () => {
    git("checkout", "-q", "-b", "side");
    const side = commit("side");
    git("checkout", "-q", "main");
    annotate(
      "v0.19.7",
      side,
      formatRecord({ sha: side, tags: ["v0.19.7"], tarballs: [] }),
    );
    expect(verifyRecord("v0.19.7", "main", dir).problems).toEqual([
      `${side} is not on main`,
    ]);
  });

  it("refuses a record that names another commit than its tag", () => {
    annotate(
      "v0.19.8",
      released,
      formatRecord({
        sha: git("rev-parse", "HEAD"),
        tags: ["v0.19.8"],
        tarballs: [],
      }),
    );
    expect(verifyRecord("v0.19.8", "main", dir).problems).toEqual([
      `v0.19.8 does not name ${git("rev-parse", "HEAD")}`,
    ]);
  });

  it("lists a tag the record names that a failed run did not create, as one still to create", () => {
    const sha = git("rev-parse", "HEAD");
    annotate(
      "v0.20.0",
      sha,
      formatRecord({
        sha,
        tags: ["v0.20.0", "@malloy-publisher/skills@0.3.0"],
        tarballs: [],
      }),
    );
    const { problems, missing } = verifyRecord("v0.20.0", "main", dir);
    expect(problems).toEqual([]);
    expect(missing).toEqual(["@malloy-publisher/skills@0.3.0"]);
  });

  it("finishes a release by its mark, not by its GitHub Release", async () => {
    git("tag", "v0.18.10", released);
    const marks = (description: string) => async (sha: string) =>
      new Map(
        sha === released
          ? [["publisher/release", { state: "success", description }]]
          : [],
      );
    const releases = [
      { tag: "v0.18.10", draft: false },
      { tag: "v0.20.0", draft: false },
    ];
    const done = await finishedTags({
      releases,
      marksOf: marks("v0.19.5"),
      cwd: dir,
    });
    // The old process's tag by its release; the record's tags by the mark.
    expect(done.has("v0.18.10")).toBe(true);
    expect(done.has("v0.19.5")).toBe(true);
    expect(done.has("@malloy-publisher/skills@0.2.0")).toBe(true);
    // Published by hand, with no mark: not finished.
    expect(done.has("v0.20.0")).toBe(false);

    const unmarked = await finishedTags({
      releases,
      marksOf: marks("v0.19.4"),
      cwd: dir,
    });
    expect(unmarked.has("v0.19.5")).toBe(false);
  });

  it("reads marks only down to a line's newest finished release, and lists the unfinished ones above it", async () => {
    // Older than the finished v0.19.5 and never marked: abandoned, or
    // finished long ago. Either way it is not read again.
    annotate(
      "v0.19.4",
      released,
      formatRecord({ sha: released, tags: ["v0.19.4"], tarballs: [] }),
    );
    const read: string[] = [];
    const done = await finishedTags({
      releases: [],
      marksOf: async (sha: string) => {
        read.push(sha);
        return new Map(
          sha === released
            ? [
                [
                  "publisher/release",
                  { state: "success", description: "v0.19.5" },
                ],
              ]
            : [],
        );
      },
      cwd: dir,
    });
    expect(done.has("v0.19.4")).toBe(true);
    expect(read.filter((sha) => sha === released)).toHaveLength(1);
    expect(unfinishedTags(done, dir)).toEqual([
      "v0.20.0",
      "v0.19.8",
      "v0.19.7",
    ]);
  });
});

describe("checkDltDigest", () => {
  const digest = `sha256:${"a".repeat(64)}`;
  const dltDigest = `sha256:${"b".repeat(64)}`;

  it("passes a release that staged both images", () => {
    expect(() =>
      checkDltDigest({ digest, dltDigest, dltImage: "true" }),
    ).not.toThrow();
  });

  it("refuses an empty -dlt digest when the commit has the -dlt image, or the plan does not say", () => {
    expect(() =>
      checkDltDigest({ digest, dltDigest: "", dltImage: "true" }),
    ).toThrow(/no -dlt image/);
    expect(() =>
      checkDltDigest({ digest, dltDigest: "", dltImage: undefined }),
    ).toThrow(/no -dlt image/);
  });

  it("accepts an empty -dlt digest only for a commit that predates the image", () => {
    expect(() =>
      checkDltDigest({ digest, dltDigest: "", dltImage: "false" }),
    ).not.toThrow();
  });

  it("has nothing to say about a release with no image at all", () => {
    expect(() =>
      checkDltDigest({ digest: "", dltDigest: "", dltImage: undefined }),
    ).not.toThrow();
  });
});
