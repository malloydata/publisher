// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { PUBLISHER_ROUTES } from "./annotation_reader";
import {
   ANNOTATION_REFERENCE_END,
   ANNOTATION_REFERENCE_START,
   annotationReference,
   withAnnotationReference,
} from "./annotation_reference";

const DOC = path.resolve(
   import.meta.dir,
   "../../../../../../docs/annotation-reference.md",
);

/** The doc as the generator writes it: a Windows checkout has CRLF line endings. */
const readDoc = () => fs.readFileSync(DOC, "utf8").replaceAll("\r\n", "\n");

describe("the generated annotation reference", () => {
   it("is what docs/annotation-reference.md holds (run `bun run generate-annotation-reference` after a registry change)", () => {
      const doc = readDoc();
      expect(doc).toContain(ANNOTATION_REFERENCE_START);
      expect(doc).toContain(ANNOTATION_REFERENCE_END);
      expect(withAnnotationReference(doc)).toBe(doc);
   });

   it("has a section for every route in the registry", () => {
      const reference = annotationReference();
      for (const route of Object.keys(PUBLISHER_ROUTES)) {
         const heading =
            route === ""
               ? "### `#` (a MOTLY tag)"
               : /^[A-Za-z]/.test(route)
                 ? `### \`#(${route})\``
                 : `### \`#${route}\``;
         expect(reference, route).toContain(heading);
      }
   });

   it("rewrites a stale reference from the registry", () => {
      const stale = `intro\n\n${ANNOTATION_REFERENCE_START}\n\nold\n\n${ANNOTATION_REFERENCE_END}\n`;
      const fresh = withAnnotationReference(stale);
      expect(fresh).not.toContain("\nold\n");
      expect(fresh).toContain("### `#(secure)`");
      expect(fresh).toContain(
         "Anywhere else: `secure-invalid`, which fails the load; inside a query, on its output or on a `type:`,",
      );
      expect(withAnnotationReference(fresh)).toBe(fresh);
   });
});
