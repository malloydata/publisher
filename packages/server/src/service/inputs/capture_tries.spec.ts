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

it("waits five minutes at most where a database did not answer, or for the time of the next try", () => {
   const tries = new CaptureTries();
   for (const minute of [0, 1, 3, 7]) tries.begin(at(minute));
   expect(tries.secondsToNext(at(7))).toBe(8 * 60);
   tries.foundAway();
   expect(tries.secondsToNext(at(7))).toBe(5 * 60);
   expect(tries.beginForQuery(at(11.9))).toBe(false);
   tries.nextIn(4_000, at(8));
   expect(tries.secondsToNext(at(8))).toBe(4);
   expect(tries.beginForQuery(at(8.1))).toBe(true);
});

it("starts one at once after an edit of its connections, and waits a minute again", () => {
   const tries = new CaptureTries();
   for (const minute of [0, 1, 3]) tries.begin(at(minute));
   expect(tries.beginForQuery(at(4))).toBe(false);
   tries.mayBeginNow();
   expect(tries.beginForQuery(at(4))).toBe(true);
   expect(tries.beginForQuery(at(4.5))).toBe(false);
   expect(tries.beginForQuery(at(5))).toBe(true);
});
