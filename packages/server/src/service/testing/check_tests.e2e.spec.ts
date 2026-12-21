// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";

// `publisher --check --check-tests` end to end, on the bundled tested-shop
// example: a real server process, its fixture set, no warehouse.

const SERVER_DIR = path.resolve(import.meta.dir, "../../..");
const EXAMPLE = path.resolve(SERVER_DIR, "../../examples/tested-shop");

const temps: string[] = [];
afterAll(() => {
   for (const dir of temps) fs.rmSync(dir, { recursive: true, force: true });
});

async function checkTests(config: string, seed = 7, extra: string[] = []) {
   // Its own state file, and none of the developer's test-run settings.
   const state = fs.mkdtempSync(path.join(os.tmpdir(), "check-tests-state-"));
   temps.push(state);
   const env = Object.fromEntries(
      Object.entries(process.env).filter(
         ([name]) => !name.startsWith("PUBLISHER_CHECK_TESTS_"),
      ),
   );
   const proc = Bun.spawn(
      [
         process.execPath,
         "src/boot/server.ts",
         "--check",
         "--check-tests",
         "--config",
         config,
         "--check-tests-seed",
         String(seed),
         "--check-tests-state",
         path.join(state, "state.json"),
         ...extra,
      ],
      { cwd: SERVER_DIR, stdout: "pipe", stderr: "pipe", env },
   );
   const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
   ]);
   return { stdout, stderr, exitCode };
}

describe("publisher --check --check-tests (e2e)", () => {
   it("passes the tested-shop example", async () => {
      const run = await checkTests(
         "../../examples/tested-shop/ci/publisher.config.json",
      );
      if (run.exitCode !== 0) console.error(run.stdout, run.stderr);
      expect(run.exitCode).toBe(0);
      expect(run.stderr).toContain("PUBLISHER_TESTS ok");
      expect(run.stderr).toContain("passed=19");
      expect(run.stderr).toContain("xfailed=1");
      expect(run.stderr).toContain("seed=7");
      expect(run.stderr).toContain("PUBLISHER_CHECK_OK");
   }, 120000);

   it("fails when a fixture breaks a test: a duplicate order fails orders.unique", async () => {
      const root = fs.mkdtempSync(
         path.join(os.tmpdir(), "publisher-check-tests-e2e-"),
      );
      temps.push(root);
      const copy = path.join(root, "tested-shop");
      fs.cpSync(EXAMPLE, copy, { recursive: true });
      const orders = path.join(
         copy,
         "tests/fixtures/small_shop/shop.orders.csv",
      );
      const lines = fs.readFileSync(orders, "utf8").trimEnd().split(/\r?\n/);
      fs.writeFileSync(orders, `${[...lines, lines[1]].join("\n")}\n`);
      const configPath = path.join(copy, "ci/publisher.config.json");
      const config = JSON.parse(fs.readFileSync(configPath, "utf8"));
      config.environments[0].packages[0].location = copy;
      fs.writeFileSync(configPath, JSON.stringify(config, null, 2));

      const run = await checkTests(configPath);
      expect(run.exitCode).toBe(1);
      expect(run.stdout).toContain("test orders.unique failed");
      expect(run.stderr).toContain("PUBLISHER_TESTS failed");
   }, 120000);

   it("fails the generated join test when a joined key repeats: a second customer c1", async () => {
      const root = fs.mkdtempSync(
         path.join(os.tmpdir(), "publisher-check-tests-e2e-"),
      );
      temps.push(root);
      const copy = path.join(root, "tested-shop");
      fs.cpSync(EXAMPLE, copy, { recursive: true });
      fs.appendFileSync(
         path.join(copy, "tests/fixtures/small_shop/shop.customers.csv"),
         "c1,Ada Again,consumer\n",
      );
      const configPath = path.join(copy, "ci/publisher.config.json");
      const config = JSON.parse(fs.readFileSync(configPath, "utf8"));
      config.environments[0].packages[0].location = copy;
      fs.writeFileSync(configPath, JSON.stringify(config, null, 2));

      const run = await checkTests(configPath);
      expect(run.exitCode).toBe(1);
      // At the join_one line, naming what the fan-out does to its measures.
      expect(run.stdout).toMatch(
         /models[\\/]orders\.malloy:\d+:\d+: error: test orders\.customer\.join_one failed: join_one customer repeats rows of orders/,
      );
   }, 120000);

   it("a source its set does not cover is a setup error, and the covered ones in its file still run", async () => {
      const root = fs.mkdtempSync(
         path.join(os.tmpdir(), "publisher-check-tests-e2e-"),
      );
      temps.push(root);
      const copy = path.join(root, "tested-shop");
      fs.cpSync(EXAMPLE, copy, { recursive: true });
      // A source over a table the fixture set lacks, written on fixtures.
      fs.appendFileSync(
         path.join(copy, "models/orders.malloy"),
         "\n#(test) rows.min=1 on=\"fixtures\"\nsource: refunds is shop.table('refunds') extend {}\n",
      );
      const configPath = path.join(copy, "ci/publisher.config.json");
      const config = JSON.parse(fs.readFileSync(configPath, "utf8"));
      config.environments[0].packages[0].location = copy;
      fs.writeFileSync(configPath, JSON.stringify(config, null, 2));

      const run = await checkTests(configPath);
      expect(run.exitCode).toBe(1);
      expect(run.stdout).toContain(
         'fixture set "small_shop" has no fixture for shop.refunds, which refunds reads',
      );
      expect(run.stdout).toContain("(test-fixture-set-incomplete)");
      // The file's other sources still run on the set.
      expect(run.stderr).toContain("passed=19");
      expect(run.stderr).toContain("xfailed=1");
   }, 120000);

   it("refuses a serving model that imports a test file", async () => {
      const root = fs.mkdtempSync(
         path.join(os.tmpdir(), "publisher-check-tests-e2e-"),
      );
      temps.push(root);
      const copy = path.join(root, "tested-shop");
      fs.cpSync(EXAMPLE, copy, { recursive: true });
      fs.writeFileSync(
         path.join(copy, "models/leaks.malloy"),
         'import "../orders.test.malloy"\n',
      );
      const configPath = path.join(copy, "ci/publisher.config.json");
      const config = JSON.parse(fs.readFileSync(configPath, "utf8"));
      config.environments[0].packages[0].location = copy;
      fs.writeFileSync(configPath, JSON.stringify(config, null, 2));

      const run = await checkTests(configPath);
      expect(run.exitCode).toBe(1);
      expect(run.stdout).toContain(
         "models/leaks.malloy imports orders.test.malloy, a test file",
      );
      expect(run.stdout).toContain("(test-import-invalid)");
   }, 120000);

   it("plants bugs and reports which ones the tests miss (mutation testing)", async () => {
      const run = await checkTests(
         "../../examples/tested-shop/ci/publisher.config.json",
         7,
         ["--check-tests-mutate", "3"],
      );
      expect(run.exitCode).toBe(0);
      // The access lines come first: deleting either is caught.
      expect(run.stderr).toMatch(
         /caught\s+models\/orders\.malloy:\d+\s+deleted `#\(authorize\)/,
      );
      expect(run.stderr).toMatch(
         /caught\s+models\/orders\.malloy:\d+\s+deleted `#\(access_filter\)/,
      );
      expect(run.stderr).toMatch(/PUBLISHER_MUTATION caught=\d+ survived=\d+/);
   }, 240000);
});

// Plain `publisher --check`, with no --check-tests: a test file's notes are
// parsed, never run, and the load still skips the file.
async function plainCheck(config: string) {
   const proc = Bun.spawn(
      [process.execPath, "src/boot/server.ts", "--check", "--config", config],
      { cwd: SERVER_DIR, stdout: "pipe", stderr: "pipe" },
   );
   const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
   ]);
   return { stdout, stderr, exitCode };
}

/** A DuckDB package with `testFile` beside its model, and its config. */
function packageWithTestFile(testFile: string): string {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-check-e2e-"));
   temps.push(root);
   const dir = path.join(root, "pkg");
   fs.mkdirSync(dir);
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: "pkg", version: "1.0.0", description: "fixture" }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: t is duckdb.sql("SELECT 1 AS id")\n`,
   );
   fs.writeFileSync(path.join(dir, "t.test.malloy"), testFile);
   const config = path.join(root, "publisher.config.json");
   fs.writeFileSync(
      config,
      JSON.stringify({
         environments: [
            { name: "env", packages: [{ name: "pkg", location: dir }] },
         ],
      }),
   );
   return config;
}

describe("publisher --check on a package's test files (e2e)", () => {
   it("fails on a malformed #(test) note in a test file, with its code, and runs nothing", async () => {
      const run = await plainCheck(
         packageWithTestFile(
            [
               'import "model.malloy"',
               "#(tests) expect.empty",
               "query: q1 is t -> { select: id }",
               "#(test) expect.rowz=[]",
               "query: q2 is t -> { select: id }",
               "#(test) expect.rows=[{ id=1 }",
               "query: q3 is t -> { select: id }",
            ].join("\n"),
         ),
      );
      expect(run.exitCode).toBe(1);
      expect(run.stdout).toContain("t.test.malloy:2:1");
      expect(run.stdout).toContain("(test-near-miss)");
      expect(run.stdout).toContain("t.test.malloy:4:1");
      expect(run.stdout).toContain("(test-unknown-key)");
      expect(run.stdout).toContain("t.test.malloy:6:1");
      expect(run.stdout).toContain("(test-unparseable)");
      expect(run.stderr).toContain("PUBLISHER_CHECK_FAILED");
      expect(run.stderr).not.toContain("PUBLISHER_TESTS");
   }, 120000);

   it("passes a well-formed test file, even one that would not compile: the load still skips it", async () => {
      const run = await plainCheck(
         packageWithTestFile(
            [
               'import "model.malloy"',
               "#(test) expect.empty",
               "query: q1 is no_such_source -> { select: id }",
            ].join("\n"),
         ),
      );
      if (run.exitCode !== 0) console.error(run.stdout, run.stderr);
      expect(run.exitCode).toBe(0);
      expect(run.stderr).toContain("PUBLISHER_CHECK_OK");
   }, 120000);
});
