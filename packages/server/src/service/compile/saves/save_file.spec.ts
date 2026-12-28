// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { sha256Hex } from "../../address/digest";
import {
   encodeObjectGraph,
   graphDifference,
   OBJECTS_PER_STEP,
} from "./object_graph";
import { packSave, unpackSaveInTurns } from "./save_file";

const note = { text: "#(authorize) $role = 'admin'" };
const VALUE = {
   sources: [{ notes: [note] }, { notes: [note] }],
   gone: undefined,
   data: { $: 1 },
};

/** A save of VALUE as format 1 wrote it. Never made again: see the spec. */
const FORMAT_1 = `
eyJmb3JtYXQiOjEsImtleSI6Ijk3ZmY4YTM1NTQ0ZGNmNDBhZDg0MDQ3MDc0NDM5ZGQ2YWEz
YTBiZTQ2OWVhNTc4YTFiMWMwMTdkOTM5ZWM2MWMiLCJyYXdCeXRlcyI6MTUyLCJwYWNrZWRC
eXRlcyI6MTIwLCJzaGEyNTYiOiI1YzIzMGM0Nzc4ZjM0NGQ5NTcwZmI4NjAyZTMzMGMzZGVl
MmRjNjc0ODczZjcwZTY1OGU4N2FiZDc1ZjEyNDNiIn0KKLUv/SCYfQMA0kYXG3BpdQjNLQwV
QSoRVfgJo6qj4V5eLGzl1b8JAamPKEsshRiBScS2wwRywdoa2CmA8XNWJP9hd+oEz0oeBnuk
WK1jf6UyQi51P0/dwjFhp07OD179Q+dLKs3t8ocCBQAyBcIzQ1KtvJmiZsUO
`;

/**
 * A failure here means the format changed. Files of format 1 are on disk, so
 * give the new format a new number, and keep this file as what format 1 is.
 */
describe("format 1 of a save", () => {
   it("reads a file written when the format was made", async () => {
      const bytes = Buffer.from(FORMAT_1, "base64");
      const { value } = await unpackSaveInTurns(sha256Hex("a model"), bytes);
      expect(graphDifference(VALUE, value)).toBeUndefined();
   });

   it("writes the same text", () => {
      expect(encodeObjectGraph(VALUE)).toBe(
         '[{"sources":[{"notes":[{"$":1}]},{"notes":[{"$":1}]}],"gone":{"$":"undefined"},"data":{"$":["object",{"$":1}]}},{"text":"#(authorize) $role = \'admin\'"}]',
      );
   });
});

it("gives others a turn while it reads a large save", async () => {
   const turnsOf = async (objects: number) => {
      const key = sha256Hex("a model");
      const value = Array.from({ length: objects }, (_, id) => ({ id }));
      const { bytes } = await packSave(key, value);
      let turns = 0;
      let reading = true;
      const other = () => {
         turns++;
         if (reading) setImmediate(other);
      };
      setImmediate(other);
      const read = await unpackSaveInTurns(key, bytes);
      reading = false;
      expect(graphDifference(value, read.value)).toBeUndefined();
      return turns;
   };
   const small = await turnsOf(1);
   expect(small).toBeGreaterThan(0);
   expect(await turnsOf(3 * OBJECTS_PER_STEP)).toBe(small + 3);
});
