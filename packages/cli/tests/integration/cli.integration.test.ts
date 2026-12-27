// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
  type TestServer,
  PERSIST_FIXTURE,
  TEST_ENV,
  TEST_PKG,
  TEST_WATCH_ENV,
  extractMaterializationId,
  runCli,
  startTestServer,
} from "../harness/server";

// Exercises the real malloy-pub binary against a real Publisher server (booted
// by the harness against the committed persist-test fixture). Each test spawns
// the CLI as a subprocess and asserts on its output and exit code, so the full
// path is covered: argument parsing, command routing, the API client, HTTP,
// and the process exit code.

describe("CLI integration (real server)", () => {
  let server: TestServer | null = null;
  let baseUrl = "";
  // Captured from the `materialize` step and reused by the get/stop tests, so
  // they don't depend on "first id in the list" or a clean server.
  let createdId = "";
  const SCOPE = ["--environment", TEST_ENV, "--package", TEST_PKG];
  // The same fixture, mounted in place with no versions (see TEST_WATCH_ENV).
  const WATCH_SCOPE = ["--environment", TEST_WATCH_ENV, "--package", TEST_PKG];

  beforeAll(async () => {
    server = await startTestServer();
    baseUrl = server.baseUrl;
  });

  afterAll(async () => {
    // If startup failed there is no server (and no URL) to clean up against.
    if (!server) {
      return;
    }
    // Best-effort: stop (to reach a terminal state) then delete any
    // materializations created during the run. Both can exit non-zero
    // depending on current state; ignore those failures.
    try {
      const list = await runCli(["list", "materialization", ...SCOPE], baseUrl);
      const ids = list.output.match(/[0-9]{13}-[a-z0-9]+/g) ?? [];
      for (const id of ids) {
        await runCli(["stop-materialization", id, ...SCOPE], baseUrl);
        await runCli(["delete", "materialization", id, ...SCOPE], baseUrl);
      }
    } catch {
      // ignore cleanup failures
    }
    await server.stop();
    server = null;
  });

  // ── read-only resources ───────────────────────────────────────────

  it("lists models", async () => {
    const r = await runCli(["list", "model", ...SCOPE], baseUrl);
    expect(r.code).toBe(0);
    expect(r.output).toContain("persist_test.malloy");
  });

  it("gets a model by path", async () => {
    const r = await runCli(
      ["get", "model", "persist_test.malloy", ...SCOPE],
      baseUrl,
    );
    expect(r.code).toBe(0);
    expect(r.output).toContain("persist_test.malloy");
  });

  it("lists databases", async () => {
    const r = await runCli(["list", "database", ...SCOPE], baseUrl);
    expect(r.code).toBe(0);
    expect(r.output).toContain("orders.csv");
  });

  // ── input validation (fails before hitting the server) ────────────

  it("rejects a non-numeric --limit", async () => {
    const r = await runCli(
      ["list", "materialization", ...SCOPE, "--limit", "abc"],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output).toContain("--limit must be an integer of at least 1");
  });

  it("rejects --limit 0, which the server refuses", async () => {
    const r = await runCli(
      ["list", "materialization", ...SCOPE, "--limit", "0"],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output).toContain("--limit must be an integer of at least 1");
  });

  // ── materialization lifecycle ─────────────────────────────────────

  it("reports no materializations initially", async () => {
    const r = await runCli(["list", "materialization", ...SCOPE], baseUrl);
    expect(r.code).toBe(0);
    expect(r.output).toContain("No materializations");
  });

  it("materializes a package and waits for completion", async () => {
    // Auto-run: the publisher compiles, builds, and auto-loads in one pass,
    // settling at MANIFEST_FILE_READY.
    const r = await runCli(["materialize", ...SCOPE, "--wait"], baseUrl);
    expect(r.code).toBe(0);
    expect(r.output).toContain("MANIFEST_FILE_READY");
    // Capture the id this run produced so the later tests are state-agnostic.
    const id = extractMaterializationId(r.output);
    expect(id).toBeDefined();
    createdId = id as string;
  });

  it("lists the run and gets it by id", async () => {
    const list = await runCli(["list", "materialization", ...SCOPE], baseUrl);
    expect(list.code).toBe(0);
    expect(list.output).toContain("MANIFEST_FILE_READY");
    expect(list.output).toContain(createdId);

    const get = await runCli(
      ["get", "materialization", createdId, ...SCOPE],
      baseUrl,
    );
    expect(get.code).toBe(0);
    expect(get.output).toContain(createdId);
  });

  it("refuses to stop the now-terminal materialization (exit 1)", async () => {
    const r = await runCli(
      ["stop-materialization", createdId, ...SCOPE],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output.toLowerCase()).toContain("cannot stop");
  });

  it("deletes the terminal materialization", async () => {
    const del = await runCli(
      ["delete", "materialization", createdId, ...SCOPE],
      baseUrl,
    );
    expect(del.code).toBe(0);
    expect(del.output).toContain("Deleted");
  });

  // ── exit-code contract on failure paths ───────────────────────────

  it("exits non-zero when --wait times out", async () => {
    const r = await runCli(
      ["materialize", ...SCOPE, "--wait", "--timeout", "0"],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output).toContain("Timed out");
  });

  it("exits non-zero (404) for a non-existent materialization", async () => {
    const r = await runCli(
      ["get", "materialization", "does-not-exist", ...SCOPE],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output.toLowerCase()).toContain("not found");
  });

  // ── schedule set / view / clear ───────────────────────────────────
  //
  // `it-env`'s package is a published version: immutable, its schedule declared in its publisher.json. A
  // schedule PATCH applies only to a package with no versions, which here is
  // the watched environment's in-place copy.

  it("sets, views, and clears a materialization schedule", async () => {
    const set = await runCli(
      ["schedule", "set", "0 6 * * *", ...WATCH_SCOPE],
      baseUrl,
    );
    expect(set.code).toBe(0);
    expect(set.output).toContain("Schedule set");

    const view = await runCli(["schedule", "view", ...WATCH_SCOPE], baseUrl);
    expect(view.code).toBe(0);
    expect(view.output).toContain("0 6 * * *");
    // A schedule forces version scope.
    expect(view.output).toContain("version");

    const clear = await runCli(["schedule", "clear", ...WATCH_SCOPE], baseUrl);
    expect(clear.code).toBe(0);
    expect(clear.output).toContain("Schedule cleared");

    const viewAfter = await runCli(
      ["schedule", "view", ...WATCH_SCOPE],
      baseUrl,
    );
    expect(viewAfter.code).toBe(0);
    expect(viewAfter.output.toLowerCase()).toContain("none");
  });

  it("clear on an already-cleared package no-ops (exit 0, never PATCHes)", async () => {
    // The prior test cleared the schedule; the persist-test fixture declares no
    // freshness, so this exercises the live no-op path: presence is `!= null`,
    // so with nothing to clear the command returns before it PATCHes rather than
    // sending a fresh `materialization` object (which would wipe a freshness
    // policy on a freshness-only package -- that survival case is unit-covered).
    const clear = await runCli(["schedule", "clear", ...WATCH_SCOPE], baseUrl);
    expect(clear.code).toBe(0);
    expect(clear.output.toLowerCase()).toContain("nothing to clear");
  });

  it("rejects an invalid cron via the server publish gate (exit 1)", async () => {
    const r = await runCli(
      ["schedule", "set", "not-a-cron", ...WATCH_SCOPE],
      baseUrl,
    );
    expect(r.code).toBe(1);
    expect(r.output.toLowerCase()).toContain("cron");
  });

  it("refuses to set a schedule on a published version, naming publisher.json (exit 1)", async () => {
    // The server answers this PATCH 409 PACKAGE_IS_VERSIONED; the CLI adds
    // where a version's schedule is declared.
    const r = await runCli(["schedule", "set", "0 6 * * *", ...SCOPE], baseUrl);
    expect(r.code).toBe(1);
    expect(r.output).toContain("409");
    expect(r.output).toContain("published versions");
    expect(r.output).toContain("publisher.json");
    // The error is logged as JSON, so its quotes arrive escaped.
    expect(r.output).toMatch(
      /materialization\\*": \{ \\*"schedule\\*": \\*"<cron>\\*" \}/,
    );
    expect(r.output).toContain("keep the package's scope");
    expect(r.output).not.toMatch(/\\*"scope\\*": \\*"version/);

    const view = await runCli(["schedule", "view", ...SCOPE], baseUrl);
    expect(view.code).toBe(0);
    expect(view.output).toContain("Version:   1.0.0");
    expect(view.output.toLowerCase()).toContain("none");
  });

  it("a published version takes its schedule from its publisher.json", async () => {
    // The versioned path: declare the schedule in publisher.json and publish.
    const pkgName = "scheduled-test";
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "cli-it-scheduled-"));
    const scoped = ["--environment", TEST_ENV, "--package", pkgName];
    try {
      fs.cpSync(PERSIST_FIXTURE, dir, { recursive: true });
      fs.writeFileSync(
        path.join(dir, "publisher.json"),
        JSON.stringify({
          name: pkgName,
          version: "1.0.0",
          materialization: { scope: "version", schedule: "0 6 * * *" },
        }),
      );
      const create = await runCli(
        ["create", "package", ...scoped, "--location", dir],
        baseUrl,
      );
      expect(create.code).toBe(0);

      const view = await runCli(["schedule", "view", ...scoped], baseUrl);
      expect(view.code).toBe(0);
      expect(view.output).toContain("Version:   1.0.0");
      expect(view.output).toContain("Scope:     version");
      expect(view.output).toContain("Schedule:  0 6 * * *");

      // Clearing it is a content change too: a new version, not a PATCH.
      const clear = await runCli(["schedule", "clear", ...scoped], baseUrl);
      expect(clear.code).toBe(1);
      expect(clear.output).toContain("409");
      expect(clear.output).toContain("publisher.json");
    } finally {
      await runCli(["delete", "package", ...scoped], baseUrl);
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("rejects an empty cron client-side (exit 1)", async () => {
    const r = await runCli(["schedule", "set", "", ...SCOPE], baseUrl);
    expect(r.code).toBe(1);
    expect(r.output.toLowerCase()).toContain("cron");
  });

  // ── listing requires a package ────────────────────────────────────

  it("refuses to list materializations without a package", async () => {
    // A materialization is a run of one package's persist sources, so there is
    // nothing to list at environment scope.
    const list = await runCli(
      ["list", "materialization", "--environment", TEST_ENV],
      baseUrl,
    );
    expect(list.code).toBe(1);
    expect(list.output).toContain("--package");
  });
});
