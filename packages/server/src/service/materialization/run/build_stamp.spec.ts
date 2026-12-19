// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The build stamp: the ownership mark's `build=` field, naming which build
// of which address wrote a table, so a later build can tell, from the table
// itself, whether a re-sent instruction was already built and whether a
// delta's boundary still describes the table.

import { describe, expect, it } from "bun:test";
import {
   buildStampField,
   parseBuildStampComment,
   parseOwnedTableMark,
   stampNames,
} from "./table_mark_sql";
import { ownedTableComment, readBuildStamp } from "./table_ownership";

const ADDRESS = "7e489f685eb7638f1e68b1dedb919b61";

describe("the build stamp", () => {
   it("is one field of the ownership mark: the address's first 12 characters, the generation, and a reseed", () => {
      const build = { address: ADDRESS, generation: 42, reseed: false };
      expect(buildStampField(build)).toBe("build=7e489f685eb7:42");
      expect(buildStampField({ ...build, reseed: true })).toBe(
         "build=7e489f685eb7:42:r",
      );
      expect(ownedTableComment("env/pkg", "db.main.t", build)).toBe(
         "malloy-publisher:table owner=env%2Fpkg table=db.main.t build=7e489f685eb7:42",
      );
      // Written on a staging table, before its location can be read.
      expect(ownedTableComment("env/pkg", undefined, build)).toBe(
         "malloy-publisher:table owner=env%2Fpkg build=7e489f685eb7:42",
      );
   });

   it("is read back with the mark, with or without a location, and a mark without one still reads", () => {
      expect(
         parseOwnedTableMark(
            "malloy-publisher:table owner=env%2Fpkg table=db.main.t build=7e489f685eb7:42:r",
         ),
      ).toEqual({
         owner: "env/pkg",
         table: "db.main.t",
         build: { address: "7e489f685eb7", generation: 42, reseed: true },
      });
      expect(
         parseBuildStampComment(
            '"malloy-publisher:table owner=env%2Fpkg build=7e489f685eb7:1"',
         ),
      ).toEqual({ address: "7e489f685eb7", generation: 1, reseed: false });
      expect(
         parseOwnedTableMark("malloy-publisher:table owner=env%2Fpkg table=t"),
      ).toEqual({ owner: "env/pkg", table: "t" });
   });

   it("names, on a staging table, the run that wrote it", () => {
      const build = {
         address: ADDRESS,
         generation: 2,
         reseed: false,
         run: "1797645515243-7pdkeokl8",
      };
      expect(buildStampField(build)).toBe(
         "build=7e489f685eb7:2@1797645515243-7pdkeokl8",
      );
      expect(
         parseBuildStampComment(
            `malloy-publisher:table owner=e ${buildStampField(build)}`,
         ),
      ).toEqual({ ...build, address: "7e489f685eb7" });
   });

   it("says a host instructed the build, and when the stamp was written, in seconds base 36", () => {
      const build = {
         address: ADDRESS,
         generation: 7,
         reseed: true,
         host: true,
         at: 1797645515,
         run: "r-1",
      };
      expect(buildStampField(build)).toBe(
         `build=7e489f685eb7:7:r:h:t${(1797645515).toString(36)}@r-1`,
      );
      expect(
         parseBuildStampComment(
            `malloy-publisher:table owner=e ${buildStampField(build)}`,
         ),
      ).toEqual({ ...build, address: "7e489f685eb7" });
      // A standalone run's stamp says no host; one with no `:t` names no time.
      expect(
         parseBuildStampComment(
            "malloy-publisher:table owner=e build=7e489f685eb7:7",
         ),
      ).toEqual({ address: "7e489f685eb7", generation: 7, reseed: false });
   });

   it("refuses a malformed stamp as it refuses any malformed mark", () => {
      for (const comment of [
         // Out of order, upper case, empty, or past any time a Date holds.
         "malloy-publisher:table owner=a build=7e489f685eb7:1:h:r",
         "malloy-publisher:table owner=a build=7e489f685eb7:1:t",
         "malloy-publisher:table owner=a build=7e489f685eb7:1:tABC",
         "malloy-publisher:table owner=a build=7e489f685eb7:1:t:h",
         "malloy-publisher:table owner=a build=7e489f685eb7:1:tzzzzzzzzz",
         "malloy-publisher:table owner=a build=",
         "malloy-publisher:table owner=a build=7e489f685eb7:0",
         "malloy-publisher:table owner=a build=7e489f685eb7:x",
         "malloy-publisher:table owner=a build=7E489F685EB7:1",
         "malloy-publisher:table owner=a table=t build=a:1 extra=1",
         "malloy-publisher:table build=a:1 owner=a",
      ]) {
         expect(parseOwnedTableMark(comment)).toBeUndefined();
      }
   });

   it("names a build only by its address and generation", () => {
      const stamp = { address: "7e489f685eb7", generation: 3, reseed: false };
      expect(stampNames(stamp, ADDRESS, 3)).toBe(true);
      expect(stampNames(stamp, ADDRESS, 4)).toBe(false);
      expect(stampNames(stamp, `f${ADDRESS}`, 3)).toBe(false);
      expect(stampNames(undefined, ADDRESS, 3)).toBe(false);
   });

   it("is read from the one table the probe finds, and is none for a view, no table or no stamp", async () => {
      const site = (rows: Record<string, unknown>[]) => ({
         dialect: "postgres",
         segments: (name: string) => name.split("."),
         run: async () => rows,
      });
      const marked = {
         kind: "TABLE",
         comment: "malloy-publisher:table owner=e%2Fp build=7e489f685eb7:9",
      };
      expect(await readBuildStamp(site([marked]), "t")).toEqual({
         address: "7e489f685eb7",
         generation: 9,
         reseed: false,
      });
      expect(await readBuildStamp(site([]), "t")).toBe("none");
      expect(
         await readBuildStamp({ ...site([marked]), dialect: "no_such" }, "t"),
      ).toBe("unsupported");
      expect(
         await readBuildStamp(site([{ ...marked, kind: "VIEW" }]), "t"),
      ).toBe("none");
      expect(
         await readBuildStamp(
            site([
               { kind: "TABLE", comment: "malloy-publisher:table owner=e" },
            ]),
            "t",
         ),
      ).toBe("none");
      expect(
         await readBuildStamp(
            {
               ...site([]),
               run: async () => {
                  throw new Error("down");
               },
            },
            "t",
         ),
      ).toBe("unread");
   });
});
