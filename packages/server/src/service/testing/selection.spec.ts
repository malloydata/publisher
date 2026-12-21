// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   contentAddress,
   inShard,
   parseShard,
   readState,
   selectsByState,
   stateKey,
   writeState,
} from "./selection";
import { readTestNote, type TestDeclaration } from "./test_note";

let dir: string;

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "selection-"));
   fs.mkdirSync(path.join(dir, "models"));
   fs.mkdirSync(path.join(dir, "tests/fixtures/s"), { recursive: true });
   fs.writeFileSync(
      path.join(dir, "models/base.malloy"),
      "source: o is duckdb.table('o')\n",
   );
   fs.writeFileSync(
      path.join(dir, "models/orders.malloy"),
      'import "base.malloy"\nsource: orders is o\n',
   );
   fs.writeFileSync(
      path.join(dir, "models/other.malloy"),
      "source: other is duckdb.table('x')\n",
   );
   fs.writeFileSync(path.join(dir, "tests/fixtures/s/shop.o.csv"), "a\n1\n");
});

afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));

function test(note = "#(test) rows.min=1"): TestDeclaration {
   return readTestNote(note, "source", "orders").tests[0];
}

const address = (t = test(), fixtureDir?: string) =>
   contentAddress({
      test: t,
      packageDir: dir,
      modelPath: "models/orders.malloy",
      ...(fixtureDir ? { fixtureDir } : {}),
   });

describe("a test's content address", () => {
   it("is the same while nothing it reaches changes", () => {
      const before = address();
      expect(address()).toBe(before);
      fs.writeFileSync(path.join(dir, "models/other.malloy"), "// edited\n");
      expect(address()).toBe(before);
   });

   it("changes with a setting that changes the verdict", () => {
      expect(address({ ...test(), maxFailures: 1 })).not.toBe(address());
   });

   it("changes with the test, its model, a model it imports, and its fixtures", () => {
      const before = address(test(), path.join(dir, "tests/fixtures/s"));
      expect(address(test("#(test) rows.min=2"))).not.toBe(address());
      const reached = [
         [
            "models/orders.malloy",
            'import "base.malloy"\nsource: orders is o extend {}\n',
         ],
         ["models/base.malloy", "source: o is duckdb.table('o2')\n"],
         ["tests/fixtures/s/shop.o.csv", "a\n2\n"],
      ];
      let last = before;
      for (const [file, text] of reached) {
         fs.writeFileSync(path.join(dir, file), text);
         const now = address(test(), path.join(dir, "tests/fixtures/s"));
         expect(now).not.toBe(last);
         last = now;
      }
   });

   it("hashes a fixture's bytes, so binary files that decode alike differ", () => {
      const fixtures = path.join(dir, "tests/fixtures/s");
      const file = path.join(fixtures, "shop.o.parquet");
      fs.writeFileSync(file, Buffer.from([0x50, 0x41, 0x80]));
      const before = address(test(), fixtures);
      fs.writeFileSync(file, Buffer.from([0x50, 0x41, 0x81]));
      expect(address(test(), fixtures)).not.toBe(before);
   });

   it("changes with the package givens a data run reads", () => {
      const withGivens = (givens: Record<string, unknown>) =>
         contentAddress({
            test: test(),
            packageDir: dir,
            modelPath: "models/orders.malloy",
            givens,
         });
      expect(withGivens({ REGION: "emea" })).not.toBe(
         withGivens({ REGION: "missing" }),
      );
   });

   it("follows an import written with a comment inside it", () => {
      fs.writeFileSync(
         path.join(dir, "models/orders.malloy"),
         'import /* shared */ { o } from "base.malloy"\nsource: orders is o\n',
      );
      const before = address();
      fs.writeFileSync(
         path.join(dir, "models/base.malloy"),
         "source: o is duckdb.table('o3')\n",
      );
      expect(address()).not.toBe(before);
   });

   it("does not change with where the note is written, only with what it says", () => {
      const moved = {
         ...test(),
         at: { url: "internal://elsewhere", range: {} },
      };
      expect(address(moved as TestDeclaration)).toBe(address());
   });
});

describe("selecting by state", () => {
   const entry = (status: string, addr = "a") => ({
      address: addr,
      status,
      ranAt: "2026-12-10T00:00:00Z",
   });

   it("changed: a test with no green result at its address", () => {
      expect(selectsByState("changed", "a", undefined)).toBe(true);
      expect(selectsByState("changed", "a", entry("passed"))).toBe(false);
      expect(selectsByState("changed", "a", entry("xfailed"))).toBe(false);
      expect(selectsByState("changed", "b", entry("passed"))).toBe(true);
      expect(selectsByState("changed", "a", entry("failed"))).toBe(true);
   });

   it("last-failed: a test whose last result did not pass", () => {
      expect(selectsByState("last-failed", "a", undefined)).toBe(false);
      expect(selectsByState("last-failed", "a", entry("failed"))).toBe(true);
      expect(selectsByState("last-failed", "a", entry("not_run"))).toBe(true);
      expect(selectsByState("last-failed", "a", entry("passed"))).toBe(false);
      expect(selectsByState("last-failed", "a", entry("skipped"))).toBe(false);
   });

   it("leaves every other selector to names, tags and paths", () => {
      expect(selectsByState("orders.*", "a", undefined)).toBeUndefined();
   });

   it("reads back what it wrote, and an unreadable file as no state", () => {
      const file = path.join(dir, "state/s.json");
      expect(readState(file)).toEqual({ version: 1, tests: {} });
      writeState(file, { k: entry("passed") });
      expect(readState(file).tests.k.status).toBe("passed");
      fs.writeFileSync(file, "{ not json");
      expect(readState(file).tests).toEqual({});
   });

   it("keeps what another shard wrote since this run read the state", () => {
      const file = path.join(dir, "state/s.json");
      writeState(file, { a: entry("passed") });
      // Two shards read the same state, then each writes its own results.
      writeState(file, { b: entry("failed") });
      writeState(file, { c: entry("passed") });
      expect(Object.keys(readState(file).tests).sort()).toEqual([
         "a",
         "b",
         "c",
      ]);
      expect(fs.existsSync(`${file}.lock`)).toBe(false);
   });

   it("keeps a fixture result and a data result of one test apart", () => {
      expect(stateKey("fixtures", "e", "p", "t")).not.toBe(
         stateKey("data", "e", "p", "t"),
      );
   });
});

describe("shards", () => {
   it("reads i/n, refusing anything else", () => {
      expect(parseShard("2/4")).toEqual({ index: 2, count: 4 });
      for (const bad of [
         "0/4",
         "5/4",
         "2",
         "a/b",
         "1/0",
         "9007199254740993/9007199254740992",
      ]) {
         expect(() => parseShard(bad)).toThrow("i/n");
      }
   });

   it("puts each address in exactly one slice", () => {
      const addresses = Array.from({ length: 200 }, (_, i) =>
         contentAddress({
            test: test(`#(test) rows.min=${i}`),
            packageDir: dir,
            modelPath: "models/orders.malloy",
         }),
      );
      const shard = (i: number) => ({ index: i, count: 3 });
      for (const a of addresses) {
         expect([1, 2, 3].filter((i) => inShard(a, shard(i)))).toHaveLength(1);
      }
      // And none is empty, for a spread of tests.
      for (const i of [1, 2, 3]) {
         expect(addresses.some((a) => inShard(a, shard(i)))).toBe(true);
      }
   });
});
