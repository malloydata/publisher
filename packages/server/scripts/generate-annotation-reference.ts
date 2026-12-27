// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rewrites the generated part of docs/annotation-reference.md from the route
 * registry (`PUBLISHER_ROUTES`, src/service/core/annotations/annotation_reader.ts).
 * src/service/core/annotations/annotation_reference.spec.ts fails until this has been run
 * after a registry change.
 */
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import {
   ANNOTATION_REFERENCE_END,
   ANNOTATION_REFERENCE_START,
   withAnnotationReference,
} from "../src/service/core/annotations/annotation_reference";

const repo = path.resolve(
   path.dirname(fileURLToPath(import.meta.url)),
   "../../..",
);
// The reference, or another file a test names.
const doc = process.argv[2] ?? path.join(repo, "docs/annotation-reference.md");

const before = fs.readFileSync(doc, "utf8");
if (
   !before.includes(ANNOTATION_REFERENCE_START) ||
   !before.includes(ANNOTATION_REFERENCE_END)
) {
   throw new Error(`${doc} has no generated annotation reference to rewrite`);
}
const after = withAnnotationReference(before);
if (after !== before) fs.writeFileSync(doc, after);
console.log(after === before ? `${doc} is up to date` : `Updated ${doc}`);
