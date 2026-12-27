// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { AsyncLocalStorage } from "node:async_hooks";
import { afterEach, beforeEach, expect, it, jest } from "bun:test";
import { IdleClose } from "./idle_instance";

const MINUTE = 60_000;
let isNeeded: boolean;
let closed: number;
let idle: IdleClose;
beforeEach(() => {
   jest.useFakeTimers();
   isNeeded = false;
   closed = 0;
   idle = new IdleClose({
      isNeeded: () => isNeeded,
      close: () => void closed++,
   });
});
afterEach(() => void jest.useRealTimers());

it("closes once, five minutes after the last use", () => {
   idle.used();
   jest.advanceTimersByTime(4 * MINUTE);
   idle.used();
   jest.advanceTimersByTime(4 * MINUTE);
   expect(closed).toBe(0);
   jest.advanceTimersByTime(MINUTE);
   expect(closed).toBe(1);
   jest.advanceTimersByTime(60 * MINUTE);
   expect(closed).toBe(1);
});

it("closes nothing that is needed, however long, and then waits as long again", () => {
   isNeeded = true;
   idle.used();
   jest.advanceTimersByTime(60 * MINUTE);
   isNeeded = false;
   expect(closed).toBe(0);
   jest.advanceTimersByTime(5 * MINUTE);
   expect(closed).toBe(1);
});

it("keeps nothing of the query that used it last", () => {
   const query = new AsyncLocalStorage<string>();
   const seen: (string | undefined)[] = [];
   const set = jest.spyOn(globalThis, "setTimeout");
   set.mockImplementation(((): ReturnType<typeof setTimeout> => {
      // A timer holds on to the context that it is set in until it ends.
      seen.push(query.getStore());
      return { unref() {} } as ReturnType<typeof setTimeout>;
   }) as unknown as typeof setTimeout);
   try {
      query.run("a query, and the model it reads", () => idle.used());
   } finally {
      set.mockRestore();
   }
   expect(seen).toEqual([undefined]);
});
