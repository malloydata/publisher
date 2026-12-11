// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { injectionOffset } from "./html_inject";

const SNIPPET = "<script id=ctx></script>";
const BOM = Buffer.from([0xef, 0xbb, 0xbf]);

/** `html` with the snippet at the offset, or undefined when the document is left alone. */
function splice(html: Buffer): Buffer | undefined {
   const at = injectionOffset(html);
   return at === undefined
      ? undefined
      : Buffer.concat([
           html.subarray(0, at),
           Buffer.from(SNIPPET, "latin1"),
           html.subarray(at),
        ]);
}

/** The document as text after the splice, read as latin1 so bytes map 1:1. */
function inject(html: string | Buffer): string {
   const buffer = typeof html === "string" ? Buffer.from(html, "latin1") : html;
   const out = splice(buffer);
   if (!out) throw new Error("document was left alone");
   return out.toString("latin1");
}

describe("injectionOffset", () => {
   it("goes after the doctype, <html> and <head>, each when present", () => {
      expect(
         inject(
            '<!doctype html><html><head><meta charset="utf-8"></head></html>',
         ),
      ).toBe(
         `<!doctype html><html><head>${SNIPPET}<meta charset="utf-8"></head></html>`,
      );
      expect(inject("<!doctype html><html><body>x")).toBe(
         `<!doctype html><html>${SNIPPET}<body>x`,
      );
      expect(inject("<!doctype html><head><title>t")).toBe(
         `<!doctype html><head>${SNIPPET}<title>t`,
      );
      expect(inject("<html><head>")).toBe(`<html><head>${SNIPPET}`);
   });

   it("keeps an authored <head>'s attributes, because the snippet follows the whole tag", () => {
      const page = `<!doctype html>\n<html lang="en" data-x='a>b'>\n<!-- c -->\n<head lang="x" class=y>\n<meta charset=utf-8>`;
      const out = inject(page);
      expect(out).toBe(
         `<!doctype html>\n<html lang="en" data-x='a>b'>\n<!-- c -->\n<head lang="x" class=y>${SNIPPET}\n<meta charset=utf-8>`,
      );
   });

   it("reads the tag names case-insensitively and only as whole names", () => {
      expect(inject("<!DOCTYPE HTML><HTML><HEAD>x")).toBe(
         `<!DOCTYPE HTML><HTML><HEAD>${SNIPPET}x`,
      );
      expect(inject("<!doctype html><header><nav>x")).toBe(
         `<!doctype html>${SNIPPET}<header><nav>x`,
      );
      expect(inject("<!doctype html><htmlx><headx>")).toBe(
         `<!doctype html>${SNIPPET}<htmlx><headx>`,
      );
   });

   it("stops before a tag that never closes", () => {
      expect(inject('<!doctype html><html><head lang="x')).toBe(
         `<!doctype html><html>${SNIPPET}<head lang="x`,
      );
      expect(inject(`<!doctype html><html a="${"x".repeat(3000)}`)).toBe(
         `<!doctype html>${SNIPPET}<html a="${"x".repeat(3000)}`,
      );
   });

   it("matches the doctype case-insensitively, with attributes", () => {
      expect(inject("<!DOCTYPE html>\n<p>hi</p>")).toBe(
         `<!DOCTYPE html>${SNIPPET}\n<p>hi</p>`,
      );
      expect(
         inject('<!DocType HTML PUBLIC "-//W3C//DTD HTML 4.01//EN"><p>'),
      ).toBe(`<!DocType HTML PUBLIC "-//W3C//DTD HTML 4.01//EN">${SNIPPET}<p>`);
   });

   it("finds a doctype after a byte-order mark, whitespace and comments", () => {
      const lead = " \t\r\n\f<!-- a --><!-- <!doctype x> -->\n";
      expect(inject(`${lead}<!doctype html><p>`)).toBe(
         `${lead}<!doctype html>${SNIPPET}<p>`,
      );
      const out = splice(
         Buffer.concat([BOM, Buffer.from(`<!-- c -->\n<!doctype html><p>`)]),
      )!;
      expect([...out.subarray(0, 3)]).toEqual([...BOM]);
      expect(out.subarray(3).toString()).toBe(
         `<!-- c -->\n<!doctype html>${SNIPPET}<p>`,
      );
   });

   it("goes after the doctype that follows an XML prolog", () => {
      expect(inject('<?xml version="1.0"?>\n<!DOCTYPE html><html>')).toBe(
         `<?xml version="1.0"?>\n<!DOCTYPE html><html>${SNIPPET}`,
      );
   });

   it("goes at the start of a document with none of the three, whatever its size", () => {
      expect(inject("<p>hi</p>")).toBe(`${SNIPPET}<p>hi</p>`);
      expect(inject("<!-- c --><p>hi</p>")).toBe(
         `${SNIPPET}<!-- c --><p>hi</p>`,
      );
      expect(inject("")).toBe(SNIPPET);
      const big = `<p>${"x".repeat(200 * 1024)}`;
      expect(inject(big)).toBe(`${SNIPPET}${big}`);
   });

   it("puts the snippet after a UTF-8 byte-order mark, never before it", () => {
      const out = splice(Buffer.concat([BOM, Buffer.from("<p>hi</p>")]))!;
      expect([...out.subarray(0, 3)]).toEqual([...BOM]);
      expect(out.subarray(3).toString()).toBe(`${SNIPPET}<p>hi</p>`);
   });

   it("leaves a UTF-16 document alone, whichever way it is ordered", () => {
      for (const bom of [
         [0xff, 0xfe],
         [0xfe, 0xff],
      ]) {
         const html = Buffer.from([...bom, 0x3c, 0x00, 0x70, 0x00]);
         expect(injectionOffset(html)).toBeUndefined();
      }
   });

   it("never takes a doctype or tag inside a later comment or script for the document's", () => {
      for (const [page, expected] of [
         [
            "<!-- x --><html><!-- <!doctype html> -->",
            `<!-- x --><html>${SNIPPET}<!-- <!doctype html> -->`,
         ],
         [
            "<html><script>var a='<!doctype html>'</script>",
            `<html>${SNIPPET}<script>var a='<!doctype html>'</script>`,
         ],
         ["<p>text</p><!doctype html>", `${SNIPPET}<p>text</p><!doctype html>`],
         ["<p>text</p><head>", `${SNIPPET}<p>text</p><head>`],
         ["<!-- <!doctype html>", `${SNIPPET}<!-- <!doctype html>`],
         ['<?xml version="1.0"', `${SNIPPET}<?xml version="1.0"`],
      ]) {
         expect(inject(page)).toBe(expected);
      }
   });

   it("does not look for a doctype past the first 64 KiB", () => {
      const page = `<!--${"x".repeat(64 * 1024)}--><!doctype html><p>`;
      expect(inject(page)).toBe(`${SNIPPET}${page}`);
   });

   it("never decodes the document, so bytes outside ASCII pass through exactly", () => {
      const body = Buffer.from([0xe9, 0xff, 0x80, 0x00, 0xc3, 0xa9]);
      for (const lead of ["<!doctype html>", "<head>"]) {
         const html = Buffer.concat([Buffer.from(lead), body]);
         const out = splice(html)!;
         expect(out.length).toBe(html.length + SNIPPET.length);
         expect(out.subarray(out.length - body.length).equals(body)).toBe(true);
      }
   });

   it("goes after a doctype padded past 1 KiB", () => {
      const doctype = `<!doctype html ${"x".repeat(3000)}>`;
      expect(inject(`${doctype}<html><body>x`)).toBe(
         `${doctype}<html>${SNIPPET}<body>x`,
      );
   });

   it("goes after a <head> whose attribute is past the tag cap", () => {
      const head = `<head data-x="${"x".repeat(3000)}">`;
      expect(inject(`<!doctype html><html>${head}<meta>`)).toBe(
         `<!doctype html><html>${head}${SNIPPET}<meta>`,
      );
   });

   describe("on adversarial input at the 2 MiB cap", () => {
      const CAP = 2 * 1024 * 1024;
      const fill = (unit: string) => unit.repeat(Math.ceil(CAP / unit.length));
      const cases: [string, string][] = [
         ["an unclosed comment", fill("<!--")],
         ["whitespace", fill(" \n")],
         ["closed comments", fill("<!---->")],
         ["unclosed doctypes", fill("<!doctype ")],
         ["unclosed html tags", fill("<html ")],
         ["unclosed quoted attributes", `<html a="${"<head ".repeat(CAP / 6)}`],
      ];
      for (const [name, html] of cases) {
         it(`is fast on ${name}`, () => {
            const started = performance.now();
            injectionOffset(Buffer.from(html, "latin1"));
            // A bound a slow or loaded runner cannot trip; a quadratic scan takes minutes.
            expect(performance.now() - started).toBeLessThan(1000);
         });
      }
   });
});
