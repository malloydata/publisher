// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   COMPILE_ROOT,
   compileFile,
   compileURL,
   diskFile,
   inCompileFolder,
   inPackageFolder,
   spelledAsImported,
   valueInPackageFolder,
} from "./compile_root";

const folder = path.resolve("/srv/data/env/a pkg/1.0.0");
const href = (...at: string[]) => pathToFileURL(path.join(folder, ...at)).href;

describe("the compile folder", () => {
   it("names a file by its path in the package alone", () => {
      expect(compileURL("sub/a b#1.malloy").href).toBe(
         pathToFileURL(path.join(COMPILE_ROOT, "sub", "a b#1.malloy")).href,
      );
   });

   it("is read from the package's own folder", () => {
      const read = (written: string) =>
         diskFile(folder, new URL(written, compileURL("sub/m.malloy")));
      expect(read("base.malloy")).toBe(path.join(folder, "sub/base.malloy"));
      // Out of the package, where the same import leads from its own folder.
      expect(read("../../2.0.0/x.malloy")).toBe(
         path.join(folder, "../2.0.0/x.malloy"),
      );
      expect(read("../../../../../x.malloy")).toBe(
         path.resolve(COMPILE_ROOT, "/x.malloy"),
      );
      expect(diskFile(folder, compileFile("m.malloy"))).toBe(
         path.join(folder, "m.malloy"),
      );
      // The package's own absolute path, as a caller on this server gives it.
      expect(diskFile(folder, href("m.malloy"))).toBe(
         path.join(folder, "m.malloy"),
      );
   });

   it("is turned back into the package's own folder, and only it", () => {
      const at = compileURL("sub/m.malloy");
      const id = `orders@${at.href}`;
      expect(inPackageFolder(id, folder)).toBe(
         `orders@${href("sub/m.malloy")}`,
      );
      expect(inPackageFolder(new URL("../../x.malloy", at).href, folder)).toBe(
         href("../x.malloy"),
      );
      expect(inPackageFolder(`no ${compileFile("m.malloy")}`, folder)).toBe(
         `no ${path.join(folder, "m.malloy")}`,
      );
      expect(inPackageFolder("orders@file:x", folder)).toBe("orders@file:x");
      expect(inCompileFolder(inPackageFolder(id, folder), folder)).toBe(id);
      // Another version's file, whose name this one's begins.
      const other = `orders@${pathToFileURL(`${folder}-rc`).href}/m.malloy`;
      expect(inCompileFolder(other, folder)).toBe(other);
   });

   it("is found again by a name with the package's folder decoded", () => {
      const id = `orders@${compileURL("sub/m.malloy").href}`;
      // Malloy decodes the URL of an import, so a plan of 0.30 named a source
      // of an imported file in the folder decoded.
      const kept = decodeURI(`orders@${href("sub/m.malloy")}`);
      expect(kept).toContain("/a pkg/");
      expect(inCompileFolder(kept, folder)).toBe(id);
      const sibling = `orders@${new URL("../2.0.0/m.malloy", compileURL("x")).href}`;
      expect(inCompileFolder(sibling, folder)).toBe(sibling);
   });

   it("is turned back inside JSON text, where a Windows path is escaped", () => {
      expect(
         inPackageFolder(
            JSON.stringify({ at: compileFile("m.malloy") }),
            folder,
         ),
      ).toBe(JSON.stringify({ at: path.join(folder, "m.malloy") }));
   });

   it("keeps the length a given's ID counts its URL by", () => {
      const id = (url: string) => `given/1:G,${url.length}:${url}`;
      expect(inPackageFolder(id(compileURL("m.malloy").href), folder)).toBe(
         id(href("m.malloy")),
      );
      // Malloy decodes the URL of an import, so it can hold a space.
      const decoded = id(decodeURI(compileURL("a é.malloy").href));
      const named = id(`${href()}/a é.malloy`);
      expect(inPackageFolder(decoded, folder)).toBe(named);
      expect(inPackageFolder(JSON.stringify([decoded]), folder)).toBe(
         JSON.stringify([named]),
      );
      // A number before a URL that is not its length stays.
      const line = `3:${compileURL("m.malloy").href}`;
      expect(inPackageFolder(line, folder)).toBe(`3:${href("m.malloy")}`);
   });

   it("is spelled as an import for a stored key, its own model's as it is", () => {
      const own = compileURL("a é.malloy").href;
      expect(spelledAsImported(`orders@${own}`, "a é.malloy")).toBe(
         `orders@${own}`,
      );
      expect(spelledAsImported(`orders@${own}`, "m.malloy")).toBe(
         `orders@${decodeURI(own)}`,
      );
      const given = (url: string) => `given/1:G,${url.length}:${url}`;
      expect(spelledAsImported(given(own), "m.malloy")).toBe(
         given(decodeURI(own)),
      );
      expect(spelledAsImported("a like '%20'", "m.malloy")).toBe(
         "a like '%20'",
      );
   });

   it("turns back a value's strings and keys, and leaves the value as it is", () => {
      const id = `o@${compileURL("m.malloy").href}`;
      const back = `o@${href("m.malloy")}`;
      const when = new Date(0);
      const value = {
         sources: { [id]: { sourceID: id, n: 1, when } },
         ids: [id],
      };
      const kept = structuredClone(value);
      expect(valueInPackageFolder(value, folder)).toEqual({
         sources: { [back]: { sourceID: back, n: 1, when } },
         ids: [back],
      });
      expect(value).toEqual(kept);
   });
});
