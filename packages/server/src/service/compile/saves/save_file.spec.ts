// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { sha256Hex } from "../../address/digest";
import { encodeObjectGraph, graphDifference } from "./object_graph";
import { unpackSave } from "./save_file";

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
   it("reads a file written when the format was made", () => {
      const bytes = Buffer.from(FORMAT_1, "base64");
      const { value } = unpackSave(sha256Hex("a model"), bytes);
      expect(graphDifference(VALUE, value)).toBeUndefined();
   });

   it("writes the same text", () => {
      expect(encodeObjectGraph(VALUE)).toBe(
         '[{"sources":[{"notes":[{"$":1}]},{"notes":[{"$":1}]}],"gone":{"$":"undefined"},"data":{"$":["object",{"$":1}]}},{"text":"#(authorize) $role = \'admin\'"}]',
      );
   });
});
