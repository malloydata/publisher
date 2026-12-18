// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

// A missing environment or package answers 404 with its own reason, so an
// operation whose path names one must declare the 404 a client generated from
// the spec will handle.

const REPO_ROOT = resolve(import.meta.dir, "../../..");
const VERBS = ["get", "put", "post", "patch", "delete"];

type SpecDoc = {
   paths: Record<
      string,
      Record<string, { responses?: Record<string, unknown> }>
   >;
};

describe("an operation that names an environment or a package declares a 404", () => {
   it.each(["api-doc.yaml", "api-doc.v1.yaml"])("%s", (file) => {
      const doc = parse(
         readFileSync(resolve(REPO_ROOT, file), "utf8"),
      ) as SpecDoc;
      const missing = Object.entries(doc.paths).flatMap(([path, item]) =>
         /\{(environmentName|packageName)\}/.test(path)
            ? VERBS.filter(
                 (verb) =>
                    item[verb] && !("404" in (item[verb].responses ?? {})),
              ).map((verb) => `${verb.toUpperCase()} ${path}`)
            : [],
      );
      expect(missing).toEqual([]);
   });
});
