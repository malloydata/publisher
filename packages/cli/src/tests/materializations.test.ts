// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, test, expect, mock, beforeEach, spyOn } from "bun:test";
import { PublisherClient } from "../api/client";
import * as materializationCommands from "../commands/materializations";
import { logger } from "../utils/logger";

describe("Materialization Commands", () => {
  beforeEach(() => {
    console.log = mock(() => {}) as any;
  });

  test("listMaterializations passes pagination through", async () => {
    const mockClient = {
      listMaterializations: mock(() =>
        Promise.resolve([{ id: "m1", status: "SUCCESS" }]),
      ),
    } as unknown as PublisherClient;

    await materializationCommands.listMaterializations(
      mockClient,
      "env",
      "pkg",
      { limit: 10, offset: 5 },
    );

    expect(mockClient.listMaterializations).toHaveBeenCalledWith(
      "env",
      "pkg",
      10,
      5,
    );
  });

  test("listMaterializations handles empty list", async () => {
    const mockClient = {
      listMaterializations: mock(() => Promise.resolve([])),
    } as unknown as PublisherClient;

    await materializationCommands.listMaterializations(
      mockClient,
      "env",
      "pkg",
    );

    expect(mockClient.listMaterializations).toHaveBeenCalledWith(
      "env",
      "pkg",
      undefined,
      undefined,
    );
  });

  test("getMaterialization fetches and prints JSON", async () => {
    const mat = { id: "m1", status: "RUNNING" };
    const mockClient = {
      getMaterialization: mock(() => Promise.resolve(mat)),
    } as unknown as PublisherClient;

    await materializationCommands.getMaterialization(
      mockClient,
      "env",
      "pkg",
      "m1",
    );

    expect(mockClient.getMaterialization).toHaveBeenCalledWith(
      "env",
      "pkg",
      "m1",
    );
  });

  test("materialize creates a run, no poll without wait", async () => {
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
      materializationAction: mock(() => Promise.resolve({})),
      getMaterialization: mock(() => Promise.resolve({ status: "PENDING" })),
    } as unknown as PublisherClient;

    await materializationCommands.materialize(mockClient, "env", "pkg", {
      forceRefresh: true,
    });

    expect(mockClient.createMaterialization).toHaveBeenCalledWith(
      "env",
      "pkg",
      {
        forceRefresh: true,
      },
    );
    // Without --wait the CLI never polls.
    expect(mockClient.materializationAction).not.toHaveBeenCalled();
    expect(mockClient.getMaterialization).not.toHaveBeenCalled();
  });

  test("materialize with wait polls until MANIFEST_FILE_READY", async () => {
    let calls = 0;
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
      getMaterialization: mock(() => {
        calls += 1;
        // The build settles only at MANIFEST_FILE_READY; keep polling until then.
        return Promise.resolve({
          id: "m1",
          status: calls >= 3 ? "MANIFEST_FILE_READY" : "PENDING",
        });
      }),
    } as unknown as PublisherClient;

    const code = await materializationCommands.materialize(
      mockClient,
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );

    expect(code).toBe(0);
    expect(calls).toBeGreaterThanOrEqual(3);
  });

  test("materialize with wait exits 2 when the run built but its manifest did not load", async () => {
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
      getMaterialization: mock(() =>
        Promise.resolve({
          id: "m1",
          status: "MANIFEST_FILE_READY",
          metadata: { autoLoad: "failed", autoLoadError: "does not compile" },
        }),
      ),
    } as unknown as PublisherClient;
    // The command returns the code rather than setting process.exitCode: a
    // test that sets it cannot put it back under Bun, which ignores
    // `process.exitCode = undefined`, so the whole run would exit 2.
    const code = await materializationCommands.materialize(
      mockClient,
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(materializationCommands.BUILT_NOT_SERVED_EXIT_CODE);
    expect(process.exitCode).toBeFalsy();
  });

  test("materialize sends each --source as sourceNames", async () => {
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
    } as unknown as PublisherClient;

    await materializationCommands.materialize(mockClient, "env", "pkg", {
      sourceNames: ["orders", "customers"],
    });

    expect(mockClient.createMaterialization).toHaveBeenCalledWith(
      "env",
      "pkg",
      { sourceNames: ["orders", "customers"] },
    );
  });

  test("--wait waits 900 seconds unless told otherwise", () => {
    expect(materializationCommands.DEFAULT_WAIT_TIMEOUT_MS).toBe(900_000);
  });

  function settledClient(items: unknown[] | undefined) {
    return {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
      getMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "MANIFEST_FILE_READY" }),
      ),
      getPackageStatus: mock(() =>
        Promise.resolve(
          items === undefined
            ? { name: "pkg" }
            : {
                name: "pkg",
                materializationSummary: { mode: "local", counts: {}, items },
              },
        ),
      ),
    } as unknown as PublisherClient;
  }

  test("materialize with wait reads the summary and exits 0 when every built item serves", async () => {
    const client = settledClient([
      {
        name: "orders",
        kind: "materialize",
        tier: "storage",
        destination: "lake",
        state: "bound",
        serves: "serves",
      },
    ]);
    const code = await materializationCommands.materialize(
      client,
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(0);
    // The summary is the server's, read off the package's serving state.
    expect(client.getPackageStatus).toHaveBeenCalledWith("env", "pkg");
  });

  test("materialize with wait exits 2 when an item it built answers live", async () => {
    const client = settledClient([
      {
        name: "orders",
        kind: "persist",
        tier: "database",
        state: "bound",
        serves: "live",
        reason: "served_copy",
      },
    ]);
    const code = await materializationCommands.materialize(
      client,
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(materializationCommands.BUILT_NOT_SERVED_EXIT_CODE);
  });

  const live = (name: string, reason: string, sourceEntityId?: string) => ({
    name,
    kind: "persist",
    tier: "database",
    state: "bound",
    serves: "live",
    reason,
    ...(sourceEntityId && { sourceEntityId }),
  });

  test("builtButNotServed leaves out an item live by design", () => {
    expect(
      materializationCommands.builtButNotServed(
        [live("orders", "unreachable"), live("gated", "row_level_gate")],
        {},
      ),
    ).toEqual([]);
  });

  test("builtButNotServed judges only what the run's manifest names", () => {
    const run = {
      manifest: { entries: { e1: {}, e2: { error: "boom" } } },
    };
    expect(
      materializationCommands
        .builtButNotServed(
          [
            live("ours", "served_copy", "e1"),
            live("failed", "served_copy", "e2"),
            live("earlier", "stale", "e9"),
          ],
          run,
        )
        .map((i) => i.name),
    ).toEqual(["ours"]);
  });

  test("builtButNotServed narrows to the sources the run named", () => {
    expect(
      materializationCommands
        .builtButNotServed(
          [live("orders", "served_copy"), live("other", "served_copy")],
          {},
          ["orders"],
        )
        .map((i) => i.name),
    ).toEqual(["orders"]);
  });

  test("materialize with wait exits 0 when the server reports no summary", async () => {
    const code = await materializationCommands.materialize(
      settledClient(undefined),
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(0);
  });

  /**
   * A settled run with `manifest`, whose package summary names `items` and
   * counts `hidden` more.
   */
  function hiddenClient(
    items: unknown[],
    hiddenItems: number,
    counts: Record<string, number>,
    manifest?: unknown,
  ) {
    const client = settledClient(items) as unknown as {
      getPackageStatus: unknown;
      getMaterialization: unknown;
    };
    client.getPackageStatus = mock(() =>
      Promise.resolve({
        name: "pkg",
        materializationSummary: { mode: "local", counts, hiddenItems, items },
      }),
    );
    client.getMaterialization = mock(() =>
      Promise.resolve({ id: "m1", status: "MANIFEST_FILE_READY", manifest }),
    );
    return client as unknown as PublisherClient;
  }

  const servedItem = {
    name: "orders",
    kind: "materialize",
    tier: "storage",
    sourceEntityId: "e-orders",
    state: "built",
    serves: "serves",
  };
  const failedItem = {
    ...servedItem,
    name: "returns",
    sourceEntityId: "e-returns",
    state: "failed",
    serves: "live",
    reason: "build_failed",
  };
  /** A current server's manifest: `entries` built only, failures beside. */
  const manifestOf = (
    built: string[],
    failures: Record<string, Record<string, unknown>>,
  ) => ({
    entries: Object.fromEntries(built.map((id) => [id, {}])),
    failures: Object.fromEntries(
      Object.entries(failures).map(([id, f]) => [
        id,
        { sourceEntityId: id, reason: "boom", ...f },
      ]),
    ),
  });

  async function runWarnings(client: PublisherClient, sourceNames?: string[]) {
    const warn = spyOn(logger, "warn");
    try {
      const code = await materializationCommands.materialize(
        client,
        "env",
        "pkg",
        { wait: true, pollIntervalMs: 1, timeoutMs: 1000, sourceNames },
      );
      return {
        code,
        text: warn.mock.calls.map((c) => String(c[0])).join("\n"),
      };
    } finally {
      warn.mockRestore();
    }
  }

  test("materialize with wait exits 1 when an item off the published surface failed", async () => {
    const { code, text } = await runWarnings(
      hiddenClient(
        [servedItem],
        2,
        { built: 2, failed: 1 },
        manifestOf(["e-orders", "e-h1"], { "e-h2": {} }),
      ),
    );
    expect(code).toBe(1);
    expect(text).toContain(
      "Materialization m1 built, but 1 item off the package's published surface failed to build.",
    );
  });

  test("materialize with wait exits 1 when a named item failed, read from failures alone", async () => {
    // A current server's entries are built-only: the failure is in
    // `failures` and nowhere else.
    const { code, text } = await runWarnings(
      hiddenClient(
        [servedItem, failedItem],
        0,
        { built: 1, failed: 1 },
        manifestOf(["e-orders"], { "e-returns": { sourceName: "returns" } }),
      ),
    );
    expect(code).toBe(1);
    expect(text).toContain(
      "Materialization m1 built, but returns failed to build. Queries on returns are answered live until a build succeeds.",
    );
  });

  test("materialize with wait exits 1 on an older server's entries error mirror", async () => {
    const { code } = await runWarnings(
      hiddenClient(
        [servedItem, failedItem],
        0,
        { built: 1, failed: 1 },
        {
          entries: { "e-orders": {}, "e-returns": { error: "boom" } },
        },
      ),
    );
    expect(code).toBe(1);
  });

  test.each([
    [true, " Run it again once what people.malloy reads is back."],
    [false, ""],
  ])(
    "a run that went without a file exits 1 and names it (retryable: %p)",
    async (retryable, again) => {
      const client = hiddenClient(
        [servedItem],
        0,
        { built: 1 },
        manifestOf(["e-orders"], {}),
      ) as unknown as { getMaterialization: unknown };
      client.getMaterialization = mock(() =>
        Promise.resolve({
          id: "m1",
          status: "MANIFEST_FILE_READY",
          metadata: {
            autoLoad: "loaded",
            omittedFiles: [
              { file: "people.malloy", reason: "model_refused", retryable },
            ],
          },
          manifest: manifestOf(["e-orders"], {}),
        }),
      );
      const { code, text } = await runWarnings(
        client as unknown as PublisherClient,
      );
      expect(code).toBe(1);
      expect(text).toContain(
        `Left out: 1 file (people.malloy). What they declare was not built; tables built before from the same text go on being used.${again}`,
      );
    },
  );

  test("a failed rebuild that keeps its old table says it is served from the last good build", async () => {
    const { code, text } = await runWarnings(
      hiddenClient(
        [servedItem, { ...failedItem, serves: "serves" }],
        0,
        { built: 1, failed: 1 },
        manifestOf(["e-orders"], { "e-returns": {} }),
      ),
    );
    expect(code).toBe(1);
    expect(text).toContain(
      "Queries on returns are served from the last good build.",
    );
    expect(text).not.toContain("answered live");
  });

  test("a --source run exits 1 when a hidden upstream it pulled in failed", async () => {
    // A run of named sources also builds their upstream sources; one off
    // the published surface that fails is this run's failure.
    const { code, text } = await runWarnings(
      hiddenClient(
        [servedItem],
        1,
        { built: 1, failed: 1 },
        manifestOf(["e-orders"], { "e-upstream": {} }),
      ),
      ["orders"],
    );
    expect(code).toBe(1);
    expect(text).toContain(
      "1 item off the package's published surface failed to build",
    );
  });

  test("a run with failures exits 1 when the summary read fails", async () => {
    // The failures are the run's own manifest's, so a summary that could not
    // be read counts them instead of passing the run.
    const client = hiddenClient(
      [],
      0,
      {},
      manifestOf([], { "e-returns": { sourceName: "returns" } }),
    ) as unknown as { getPackageStatus: unknown };
    client.getPackageStatus = mock(() => Promise.reject(new Error("503")));
    const { code, text } = await runWarnings(
      client as unknown as PublisherClient,
    );
    expect(code).toBe(1);
    expect(text).toContain("Could not read the materialization summary");
    expect(text).toContain(
      "Materialization m1 built, but 1 item failed to build.",
    );
  });

  test("a run whose build and manifest load both failed exits 1, not 2", async () => {
    const client = hiddenClient(
      [],
      0,
      {},
      manifestOf(["e-orders"], { "e-returns": {} }),
    ) as unknown as { getMaterialization: unknown };
    client.getMaterialization = mock(() =>
      Promise.resolve({
        id: "m1",
        status: "MANIFEST_FILE_READY",
        metadata: { autoLoad: "failed", autoLoadError: "does not compile" },
        manifest: manifestOf(["e-orders"], { "e-returns": {} }),
      }),
    );
    const { code, text } = await runWarnings(
      client as unknown as PublisherClient,
    );
    expect(code).toBe(1);
    expect(text).toContain("built but not served: does not compile");
    expect(text).toContain(
      "Materialization m1 built, but 1 item off the package's published surface failed to build.",
    );
  });

  test("a run with failures exits 1 on a server with no summary", async () => {
    const client = hiddenClient(
      [],
      0,
      {},
      manifestOf([], { "e-returns": {}, "e-orders": {} }),
    ) as unknown as { getPackageStatus: unknown };
    client.getPackageStatus = mock(() =>
      Promise.resolve({ name: "pkg", serveVerdicts: [] }),
    );
    const { code, text } = await runWarnings(
      client as unknown as PublisherClient,
    );
    expect(code).toBe(1);
    expect(text).toContain(
      "Materialization m1 built, but 2 items failed to build.",
    );
  });

  test("a failure the summary still shows from an earlier run is not this run's", async () => {
    const { code } = await runWarnings(
      hiddenClient(
        [servedItem, failedItem],
        1,
        { built: 1, failed: 2 },
        manifestOf(["e-orders"], {}),
      ),
      ["orders"],
    );
    expect(code).toBe(0);
  });

  test("a refused source is not a build failure", async () => {
    const { code } = await runWarnings(
      hiddenClient(
        [servedItem, { ...failedItem, state: "refused" }],
        0,
        { built: 1, refused: 1 },
        manifestOf(["e-orders"], { "e-returns": { refused: true } }),
      ),
    );
    expect(code).toBe(0);
  });

  test("materialize with wait exits 0 when every hidden item built", async () => {
    const code = await materializationCommands.materialize(
      hiddenClient(
        [servedItem],
        2,
        { built: 3 },
        manifestOf(["e-orders", "e-h1", "e-h2"], {}),
      ),
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(0);
  });

  describe("what a --wait run prints about the extracts it built", () => {
    const STARTED = "2026-12-12T10:00:00.000Z";

    /** A settled run of a package with no `#(materialize)` item, with `entries` in its manifest. */
    function extractOnlyClient(entries: Record<string, unknown>) {
      const client = settledClient([]) as unknown as {
        getMaterialization: unknown;
      };
      client.getMaterialization = mock(() =>
        Promise.resolve({
          id: "m1",
          status: "MANIFEST_FILE_READY",
          startedAt: STARTED,
          manifest: { entries, failures: {} },
        }),
      );
      return client as unknown as PublisherClient;
    }

    async function printed(client: PublisherClient) {
      const write = spyOn(process.stdout, "write");
      try {
        await materializationCommands.materialize(client, "env", "pkg", {
          wait: true,
          pollIntervalMs: 1,
          timeoutMs: 1000,
        });
        return write.mock.calls.map((c) => String(c[0])).join("");
      } finally {
        write.mockRestore();
      }
    }

    test("says the run built an extract, not that the package materializes nothing", async () => {
      const text = await printed(
        extractOnlyClient({
          ext: { extract: {}, builtAt: "2026-12-12T10:00:05.000Z" },
        }),
      );
      expect(text).toContain(
        "Package pkg has no #(materialize) or #(rollup) item. This run built 1 extract.",
      );
      expect(text).not.toContain("materializes nothing");
    });

    test("still says the run built an extract when the package status is refused, as on a build worker", async () => {
      const client = extractOnlyClient({
        ext: { extract: {}, builtAt: "2026-12-12T10:00:05.000Z" },
      }) as unknown as { getPackageStatus: unknown };
      client.getPackageStatus = mock(() =>
        Promise.reject(new Error("403 ROLE_NOT_SERVING")),
      );
      const text = await printed(client as unknown as PublisherClient);
      expect(text).toContain("This run built 1 extract.");
    });

    test("does not say an extract was built when its entry was carried forward", async () => {
      const text = await printed(
        extractOnlyClient({
          ext: { extract: {}, builtAt: "2026-12-11T10:00:00.000Z" },
        }),
      );
      expect(text).toContain("Package pkg materializes nothing.");
      expect(text).not.toContain("This run built");
    });
  });

  test("summaryLines gives one line per item, with its reason and fix", () => {
    expect(
      materializationCommands.summaryLines([
        {
          name: "by_month",
          kind: "view",
          source: "orders",
          tier: "storage",
          state: "awaiting_build",
          serves: "after_build",
        },
        {
          name: "orders",
          kind: "persist",
          tier: "database",
          destination: "warehouse",
          state: "bound",
          serves: "live",
          reason: "inherited_gate",
          fixes: ["Move the gate onto the source itself."],
        },
      ]),
    ).toEqual([
      "view orders -> by_month (storage): awaiting build; served from its table once built",
      "persist orders (database on warehouse): bound; answered live, reason inherited_gate; fix: Move the gate onto the source itself.",
    ]);
  });

  test("materialize with wait throws on a FAILED build (non-zero exit)", async () => {
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "PENDING" }),
      ),
      getMaterialization: mock(() =>
        Promise.resolve({ id: "m1", status: "FAILED", error: "boom" }),
      ),
    } as unknown as PublisherClient;

    await expect(
      materializationCommands.materialize(mockClient, "env", "pkg", {
        wait: true,
        pollIntervalMs: 1,
        timeoutMs: 1000,
      }),
    ).rejects.toThrow(/FAILED/);
  });

  test("materialize with wait throws when a host-bound package refuses the run (409)", async () => {
    const mockClient = {
      createMaterialization: mock(() =>
        Promise.reject(
          new Error(
            "409: this package's tables are served from a host manifest; a local run would build tables it cannot serve",
          ),
        ),
      ),
      getMaterialization: mock(() => Promise.resolve({})),
    } as unknown as PublisherClient;

    await expect(
      materializationCommands.materialize(mockClient, "env", "pkg", {
        wait: true,
        pollIntervalMs: 1,
        timeoutMs: 1000,
      }),
    ).rejects.toThrow(/host manifest/);
    expect(mockClient.getMaterialization).not.toHaveBeenCalled();
  });

  test("stopMaterialization calls action cancel", async () => {
    const mockClient = {
      materializationAction: mock(() =>
        Promise.resolve({ id: "m1", status: "CANCELLED" }),
      ),
    } as unknown as PublisherClient;

    await materializationCommands.stopMaterialization(
      mockClient,
      "env",
      "pkg",
      "m1",
    );

    expect(mockClient.materializationAction).toHaveBeenCalledWith(
      "env",
      "pkg",
      "m1",
      "cancel",
    );
  });

  test("deleteMaterialization calls delete API", async () => {
    const mockClient = {
      deleteMaterialization: mock(() => Promise.resolve()),
    } as unknown as PublisherClient;

    await materializationCommands.deleteMaterialization(
      mockClient,
      "env",
      "pkg",
      "m1",
    );

    expect(mockClient.deleteMaterialization).toHaveBeenCalledWith(
      "env",
      "pkg",
      "m1",
    );
  });

  describe("summaryText", () => {
    const built = {
      name: "orders",
      kind: "materialize",
      tier: "database",
      destination: "duckdb",
      state: "built",
      serves: "serves",
    };

    test("says a package materializes nothing only when nothing is counted", () => {
      expect(
        materializationCommands.summaryText("pkg", {
          items: [],
          hiddenItems: 0,
          counts: {},
        }),
      ).toEqual(["Package pkg materializes nothing."]);
    });

    const STARTED = "2026-12-12T10:00:00.000Z";
    const AFTER = "2026-12-12T10:00:05.000Z";
    const BEFORE = "2026-12-11T10:00:00.000Z";

    test("counts the extracts a run built, and says the package has no item when that is all it built", () => {
      const run = {
        startedAt: STARTED,
        manifest: {
          entries: {
            e1: { extract: {}, builtAt: AFTER },
            e2: { extract: {}, builtAt: AFTER },
            e3: { builtAt: AFTER },
            e4: { extract: {}, builtAt: AFTER, error: "boom" },
          },
        },
      };
      const built = materializationCommands.extractsBuilt(run);
      expect(built).toBe(2);
      expect(
        materializationCommands.summaryText(
          "pkg",
          { items: [], hiddenItems: 0, counts: {} },
          built,
        ),
      ).toEqual([
        "Package pkg has no #(materialize) or #(rollup) item. This run built 2 extracts.",
      ]);
      expect(
        materializationCommands.summaryText(
          "pkg",
          { items: [], hiddenItems: 0, counts: {} },
          1,
        ),
      ).toEqual([
        "Package pkg has no #(materialize) or #(rollup) item. This run built 1 extract.",
      ]);
    });

    test("does not count an entry carried forward from an earlier run as built", () => {
      // A --source run leaves other extracts as they were: their entries ride the manifest with their old builtAt.
      const run = {
        startedAt: STARTED,
        manifest: {
          entries: {
            untouched: { extract: {}, builtAt: BEFORE },
            fresh: { extract: {}, builtAt: AFTER },
          },
        },
      };
      expect(materializationCommands.extractsBuilt(run)).toBe(1);
      expect(
        materializationCommands.extractsBuilt({
          startedAt: STARTED,
          manifest: { entries: { untouched: run.manifest.entries.untouched } },
        }),
      ).toBe(0);
    });

    test("names what a run built beside the items it lists, and beside hidden items", () => {
      const lines = materializationCommands.summaryText(
        "pkg",
        { items: [built], hiddenItems: 1, counts: { built: 2 } },
        1,
      );
      expect(lines.at(-1)).toBe("  This run also built 1 extract.");
      expect(
        materializationCommands.summaryText(
          "pkg",
          { items: [], hiddenItems: 1, counts: { built: 1 } },
          2,
        ),
      ).toContain("This run also built 2 extracts.");
    });

    test("counts the items off the published surface when none can be named", () => {
      // The run built one source that index.malloy does not export: the
      // server counts it in hiddenItems and leaves `items` empty. This used
      // to print "Package pkg materializes nothing it can name here."
      expect(
        materializationCommands.summaryText("pkg", {
          items: [],
          hiddenItems: 1,
          counts: { built: 1, awaiting_build: 0, failed: 0 },
        }),
      ).toEqual([
        "Materialization summary (pkg): 1 item off the package's published surface, counted but not named: 1 built.",
      ]);
    });

    test("adds a line for hidden items after the named ones", () => {
      expect(
        materializationCommands.summaryText("pkg", {
          items: [built],
          hiddenItems: 2,
          counts: { built: 3 },
        }),
      ).toEqual([
        "Materialization summary (pkg):",
        "  materialize orders (database on duckdb): built; served from its table",
        "  and 2 items off the package's published surface, counted but not named",
      ]);
    });
  });
});
