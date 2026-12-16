// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The builder writes only the key/value style the server loads: quoted
 * strings and enums, `@false` for off, and no `break` at all when a tile
 * starts no new row. An old form (`layout=grid`, `kind=text`,
 * `autorun=false`, `break=false`) fails the load, so the builder must never
 * write one, and must keep reading a file written either way.
 */

import { describe, expect, it } from "bun:test";
import { isTextTile, type DashboardDocument } from "./document";
import { readDashboardDocument, readFailed } from "./readDocument";
import {
   spliceDashboardDocument,
   spliceFailed,
   syntaxErrors,
} from "./spliceDocument";
import { openDocument } from "./testing/fixtures";

async function writes(
   source: string,
   edit: (document: DashboardDocument) => void,
): Promise<string> {
   const next = structuredClone(await openDocument(source));
   edit(next);
   const result = await spliceDashboardDocument(source, next);
   if (spliceFailed(result)) throw new Error(result.reason);
   expect(await syntaxErrors(result.source)).toEqual([]);
   return result.source;
}

const GRID = `## artifact { layout="grid" title="G" tiles=["intro" { kind="text" colspan=6 break }, "a_tiles -> x" { colspan=6 break }] } dashboard { columns=12 }
import { a } from "../m.malloy"

##|(markdown) intro
Hello.
|##

source: a_tiles is a extend {
  view: x is vx
}
`;

describe("the builder writes the preferred key forms", () => {
   it("writes no break when a tile's break is turned off, on either kind of entry", async () => {
      const out = await writes(GRID, (d) => {
         for (const tile of d.tiles) delete tile.break;
      });
      expect(out).toContain(
         'tiles=["intro" { kind="text" colspan=6 }, "a_tiles -> x" { colspan=6 }]',
      );
      expect(out).not.toMatch(/\bbreak\b/);
   });

   it("writes a turned-on break as a bare flag", async () => {
      const out = await writes(
         GRID.replace(" colspan=6 break }]", " colspan=6 }]"),
         (d) => {
            for (const tile of d.tiles) tile.break = true;
         },
      );
      expect(out).toContain('"a_tiles -> x" { colspan=6 break }');
      expect(out).not.toMatch(/break=/);
   });

   it("writes autorun as a MOTLY boolean, never the string false or true", async () => {
      const off = await writes(GRID, (d) => {
         d.autorun = false;
      });
      expect(off).toContain("autorun=@false");
      expect(off).not.toMatch(/autorun=false/);
      const on = await writes(off, (d) => {
         d.autorun = true;
      });
      expect(on).toContain("autorun=@true");
      expect(on).not.toMatch(/autorun=true/);
   });

   it("writes a new text tile's entry with its name and kind quoted", async () => {
      const out = await writes(GRID, (d) => {
         d.tiles.push({ kind: "text", name: "outro", markdown: "Bye." });
      });
      expect(out).toContain('"outro" { kind="text" }');
      expect(out).not.toMatch(/kind=text/);
   });

   it("writes a layout switch quoted", async () => {
      const out = await writes(
         GRID.replace(" dashboard { columns=12 }", ""),
         (d) => {
            d.layout = "linear";
         },
      );
      expect(out).toContain('layout="linear"');
   });
});

describe("the builder reads either spelling", () => {
   it("reads a bare autorun as on, as the server does", async () => {
      const read = await readDashboardDocument(
         GRID.replace('title="G"', 'title="G" autorun'),
      );
      if (readFailed(read)) throw new Error(read.reason);
      expect(read.document.autorun).toBe(true);
   });

   it("keeps a quoted text tile a text tile through a reorder", async () => {
      const out = await writes(GRID, (d) => {
         d.tiles.reverse();
      });
      expect(out).toContain(
         'tiles=["a_tiles -> x" { colspan=6 break }, "intro" { kind="text" colspan=6 break }]',
      );
      const read = await readDashboardDocument(out);
      if (readFailed(read)) throw new Error(read.reason);
      expect(read.document.tiles.filter(isTextTile).map((t) => t.name)).toEqual(
         ["intro"],
      );
   });

   it("still reads an entry written with a bare name and kind=text", async () => {
      const read = await readDashboardDocument(
         GRID.replace('"intro" { kind="text"', "intro { kind=text"),
      );
      if (readFailed(read)) throw new Error(read.reason);
      expect(read.document.tiles.filter(isTextTile).map((t) => t.name)).toEqual(
         ["intro"],
      );
   });
});
