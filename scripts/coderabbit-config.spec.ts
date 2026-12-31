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
// `.coderabbit.yaml` stays in configuration format 2 and leaves path-scoped
// rules to the documents. Check a wider edit against the schema the file names.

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

describe(".coderabbit.yaml", () => {
  const config = Bun.YAML.parse(readFileSync(CONFIG, "utf8")) as {
    version?: unknown;
    reviews?: Record<string, unknown>;
  };

  it("stays on configuration format 2", () => {
    // Format 3 moves settings this file pins into CodeRabbit's web app.
    expect(config.version === undefined || config.version === 2).toBe(true);
  });

  it("leaves path-scoped rules to the instruction documents", () => {
    // Both apply, so a rule kept in both reads twice.
    expect(config.reviews?.path_instructions).toBeUndefined();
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
