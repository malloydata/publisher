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

async function checkTests(config: string, seed = 7) {
   const proc = Bun.spawn(
      [
         process.execPath,
         "src/server.ts",
         "--check",
         "--check-tests",
         "--config",
         config,
         "--check-tests-seed",
         String(seed),
      ],
      { cwd: SERVER_DIR, stdout: "pipe", stderr: "pipe" },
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
      expect(run.stderr).toContain("passed=18");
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
      const lines = fs.readFileSync(orders, "utf8").trimEnd().split("\n");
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
});
