// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { CaptureTries } from "./capture_tries";

const MINUTE = 60_000;
const at = (minutes: number) => new Date(1_000_000_000_000 + minutes * MINUTE);

describe("when a query starts a capture", () => {
   it("starts the first at once, and of many queries only one", () => {
      const tries = new CaptureTries();
      expect(tries.beginForQuery(at(0))).toBe(true);
      expect(tries.beginForQuery(at(0))).toBe(false);
   });

   it("waits a minute, then twice as long each time, up to a day", () => {
      const tries = new CaptureTries();
      const waits: number[] = [];
      let now = 0;
      tries.begin(at(now));
      for (let n = 0; n < 13; n++) {
         let wait = 1;
         while (!tries.beginForQuery(at(now + wait))) wait++;
         waits.push(wait);
         now += wait;
      }
      expect(waits.slice(0, 5)).toEqual([1, 2, 4, 8, 16]);
      expect(waits.slice(-2)).toEqual([1440, 1440]);
   });
});

describe("what a refused file answers", () => {
   const table = {
      connectionName: "wh",
      kind: "table" as const,
      asked: "hidden_place.orders",
      lacks: "schema" as const,
   };
   const said = (tries: CaptureTries) => tries.refusedFile("m.malloy", table);

   it("says by the last try why, and names the table to the operator alone", () => {
      const tries = new CaptureTries();
      tries.ended([
         { ...table, reason: "table_unreadable", detail: "no hidden_place" },
      ]);
      const { detail, ...caller } = said(tries);
      expect(caller).toMatchObject({ code: "load-model-refused" });
      expect(caller.message).toContain("gone or could not be read");
      expect(JSON.stringify(caller)).not.toContain("hidden_place");
      expect(detail).toEqual({ connection: "wh", table: table.asked });
      // The next try ends otherwise: the first one's reason is not kept.
      tries.ended([{ ...table, reason: "not_finished" }]);
      expect(said(tries).message).toContain(
         "something that it reads could not be read",
      );
   });

   it("has fixed words after a restart, until a try ends", () => {
      expect(said(new CaptureTries()).message).toBe(
         "Model file m.malloy is refused: something that it reads could not be read. Publisher will try again.",
      );
   });

   it("masks a signed link", () => {
      const link = {
         ...table,
         asked: "s3://b/hidden_place.csv?X-Amz-Signature=0123abcd",
      };
      const tries = new CaptureTries();
      tries.ended([{ ...link, reason: "table_unreadable" }]);
      const { detail, ...caller } = tries.refusedFile("m.malloy", link);
      expect(detail?.table).toContain("hidden_place.csv");
      expect(detail?.table).not.toContain("0123abcd");
      expect(JSON.stringify(caller)).not.toContain("hidden_place");
      expect(JSON.stringify(caller)).not.toContain("0123abcd");
   });

   it("quotes no SQL text, which may hold what a caller may not see", () => {
      const sql = { ...table, kind: "sql" as const, asked: "SELECT secret" };
      const refused = new CaptureTries().refusedFile("m.malloy", sql);
      expect(JSON.stringify(refused)).not.toContain("SELECT");
   });
});
