// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { EventLoopLag } from "./event_loop_lag";

describe("EventLoopLag", () => {
   const clocked = () => {
      let time = 0;
      const lag = new EventLoopLag(() => time);
      return {
         lag,
         advance: (ms: number) => {
            time += ms;
         },
      };
   };

   // The ranges allow for the histogram's three significant digits.
   it("reports a block at its length once the late sample runs", () => {
      const { lag, advance } = clocked();
      for (let i = 0; i < 5; i++) {
         advance(20);
         lag.sample();
      }
      advance(3020);
      lag.sample();
      expect(lag.read().max).toBeWithin(2990, 3010);
   });

   it("reports a block read before the late sample runs, and again at full length after", () => {
      const { lag, advance } = clocked();
      advance(2020);
      expect(lag.read().max).toBeWithin(1990, 2010);
      advance(1000);
      lag.sample();
      expect(lag.read().max).toBeWithin(2990, 3010);
   });

   it("starts a new window at each read", () => {
      const { lag, advance } = clocked();
      advance(1020);
      lag.sample();
      lag.read();
      advance(20);
      lag.sample();
      expect(lag.read().max).toBeLessThan(1);
   });

   it("reads zero when nothing was sampled and nothing is overdue", () => {
      const { lag, advance } = clocked();
      advance(5);
      expect(lag.read()).toEqual({ p50: 0, p99: 0, max: 0 });
   });
});
