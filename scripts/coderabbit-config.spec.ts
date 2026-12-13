// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Checks CodeRabbit's configuration: `.coderabbit.yaml` and the instruction
// documents in `.coderabbit/instructions/*.md`.
//
// CodeRabbit validates every document before a review, and one invalid
// document rejects the whole set: the review stops with a check-run error, on
// every pull request, until the file is fixed
// (docs.coderabbit.ai/configuration/documents). This repeats its rules here so
// a bad edit fails CI on the pull request that makes it, instead of silently
// stopping reviews after it merges.
//
// It also checks that each `paths` glob matches a tracked file. A glob that
// matches nothing is valid to CodeRabbit, so an instruction whose code moved
// stops applying and nothing says so.
//
// `.coderabbit.yaml` is in configuration format 3, which refuses an unknown key
// and stops the review. The check here is narrow: the file parses, says
// `version: 3`, and carries none of the format 2 keys format 3 refuses. Check a
// wider edit against the schema the file names.

import { describe, expect, it } from "bun:test";
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

const ROOT = path.resolve(import.meta.dir, "..");
const CONFIG = path.join(ROOT, ".coderabbit.yaml");
const DIR = path.join(ROOT, ".coderabbit", "instructions");

const FIELDS = new Set(["id", "name", "paths", "exclude", "enabled"]);
const ID = /^[A-Za-z0-9][A-Za-z0-9._-]{0,49}$/;
const MAX_DOCUMENTS = 100;
const MAX_TOTAL_BYTES = 2 * 1024 * 1024;
const MAX_BODY_CHARS = 20_000;

type Document = { file: string; text: string; front: string; body: string };

function documents(): Document[] {
  return readdirSync(DIR, { recursive: true, encoding: "utf8" })
    .filter((f) => f.endsWith(".md") && path.basename(f) !== "README.md")
    .sort()
    .map((file) => {
      // A Windows checkout may turn these to CRLF; CodeRabbit reads them either way.
      const text = readFileSync(path.join(DIR, file), "utf8").replace(
        /\r\n/g,
        "\n",
      );
      const match = /^---\n([\s\S]*?)\n---\n([\s\S]*)$/.exec(text);
      return {
        file,
        text,
        front: match?.[1] ?? "",
        body: match?.[2] ?? "",
      };
    });
}

const tracked = execFileSync("git", ["ls-files"], {
  cwd: ROOT,
  encoding: "utf8",
})
  .split("\n")
  .filter(Boolean);

/** Format 2 keys that format 3 refuses at any depth. */
const FORMAT_2_KEYS = new Set([
  "path_instructions",
  "pre_merge_checks",
  "high_level_summary",
  "high_level_summary_instructions",
  "auto_incremental_review",
  "auto_pause_after_reviewed_commits",
  "finishing_touches",
]);

/** Format 2 top-level sections whose settings moved under `reviews` or `fun`. */
const FORMAT_2_SECTIONS = new Set([
  "chat",
  "knowledge_base",
  "tone_instructions",
]);

function keysOf(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(keysOf);
  if (value === null || typeof value !== "object") return [];
  return Object.entries(value).flatMap(([k, v]) => [k, ...keysOf(v)]);
}

describe(".coderabbit.yaml", () => {
  const config = Bun.YAML.parse(readFileSync(CONFIG, "utf8")) as Record<
    string,
    unknown
  >;

  it("is configuration format 3", () => {
    expect(config.version).toBe(3);
  });

  it("carries no format 2 key", () => {
    expect(keysOf(config).filter((k) => FORMAT_2_KEYS.has(k))).toEqual([]);
    expect(Object.keys(config).filter((k) => FORMAT_2_SECTIONS.has(k))).toEqual(
      [],
    );
  });
});

describe("CodeRabbit instruction documents", () => {
  const docs = documents();

  it("stay inside CodeRabbit's limits", () => {
    expect(docs.length).toBeGreaterThan(0);
    expect(docs.length).toBeLessThanOrEqual(MAX_DOCUMENTS);
    const bytes = docs.reduce((n, d) => n + Buffer.byteLength(d.text), 0);
    expect(bytes).toBeLessThanOrEqual(MAX_TOTAL_BYTES);
  });

  it("have unique ids", () => {
    const ids = docs.map((d) => Bun.YAML.parse(d.front)?.id);
    expect(new Set(ids).size).toBe(ids.length);
  });

  for (const doc of docs) {
    describe(doc.file, () => {
      it("opens with front matter CodeRabbit accepts", () => {
        expect(doc.front).not.toBe("");
        // Bun's parser keeps the last of two equal keys; CodeRabbit refuses them.
        const keys = doc.front
          .split("\n")
          .map((line) => /^([^\s#][^:]*):/.exec(line)?.[1])
          .filter((k): k is string => k !== undefined);
        expect(new Set(keys).size).toBe(keys.length);
        for (const key of keys) expect(FIELDS).toContain(key);

        const front = Bun.YAML.parse(doc.front) as Record<string, unknown>;
        expect(typeof front.id).toBe("string");
        expect(front.id as string).toMatch(ID);
        if (front.name !== undefined) {
          expect(typeof front.name).toBe("string");
          expect((front.name as string).length).toBeGreaterThanOrEqual(1);
          expect((front.name as string).length).toBeLessThanOrEqual(50);
        }
        if (front.enabled !== undefined)
          expect(typeof front.enabled).toBe("boolean");
        for (const field of ["paths", "exclude"]) {
          const globs = front[field];
          if (globs === undefined) continue;
          expect(Array.isArray(globs)).toBe(true);
          for (const glob of globs as unknown[]) {
            expect(typeof glob).toBe("string");
            expect(path.isAbsolute(glob as string)).toBe(false);
            expect((glob as string).split("/")).not.toContain("..");
          }
        }
      });

      it("has an instruction body inside the size limit", () => {
        const body = doc.body.replace(/<!--[\s\S]*?-->/g, "").trim();
        expect(body.length).toBeGreaterThan(0);
        expect(doc.body.length).toBeLessThanOrEqual(MAX_BODY_CHARS);
      });

      it("matches a tracked file with each of its paths", () => {
        const front = Bun.YAML.parse(doc.front) as { paths?: string[] };
        for (const glob of front.paths ?? []) {
          const matcher = new Bun.Glob(glob);
          expect({
            glob,
            matches: tracked.some((f) => matcher.match(f)),
          }).toEqual({
            glob,
            matches: true,
          });
        }
      });
    });
  }
});
