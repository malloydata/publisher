// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import { roundInputs, serves } from "./check_round";
import type { InputName } from "./read_inputs";

const table = (asked: string): InputName => ({
   connectionName: "wh",
   kind: "table",
   asked,
});
const named = (...names: string[]) => names.map((name) => ({ name }));
const CHECKED: Record<string, Date> = {
   a: new Date(3),
   b: new Date(1),
   c: new Date(2),
};
const names = (parts: Partial<Parameters<typeof roundInputs>[0]>) =>
   roundInputs(
      { waitedFor: [], broken: [], inUse: [], ...parts },
      ({ asked }) => CHECKED[asked],
   ).map((input) => input.asked);

it("reads what is waited for, then what is broken, then the rest in use", () => {
   expect(
      names({
         waitedFor: [table("a")],
         broken: [table("c")],
         inUse: [table("b")],
      }),
   ).toEqual(["a", "c", "b"]);
});

it("begins each part with what was never checked, then what was checked longest ago", () => {
   const inUse = ["a", "b", "new", "c", "newer"].map(table);
   expect(names({ inUse })).toEqual(["new", "newer", "b", "c", "a"]);
});

it("reads an input once, though several need it, and tells a table from a text", () => {
   const text: InputName = { ...table("a"), kind: "sql" };
   expect(
      roundInputs(
         {
            waitedFor: [table("a"), table("a")],
            broken: [table("a")],
            inUse: [text, table("a")],
         },
         () => undefined,
      ),
   ).toEqual([table("a"), text]);
});

it("looks once for what each of them needs", () => {
   const [read] = roundInputs(
      {
         waitedFor: [
            { ...table("a"), columns: named("id") },
            {
               ...table("a"),
               columns: named("id", "total"),
               mayWakeCompute: true,
            },
         ],
         broken: [],
         inUse: [{ ...table("a"), columns: named("day") }],
      },
      () => undefined,
   );
   expect(read).toEqual({
      ...table("a"),
      columns: named("id", "total", "day"),
      mayWakeCompute: true,
   });
   expect(serves(read, { ...table("a"), columns: named("day") })).toBe(true);
   expect(serves(read, { ...table("a"), columns: named("other") })).toBe(false);
   const typed = [{ name: "id", nativeType: "date" }];
   expect(serves(read, { ...table("a"), columns: typed })).toBe(false);
   expect(serves(table("a"), read)).toBe(false);
});
