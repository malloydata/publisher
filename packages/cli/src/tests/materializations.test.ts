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

  /** A settled run whose summary names `items` and counts `hidden` more. */
  function hiddenClient(
    items: unknown[],
    hiddenItems: number,
    counts: Record<string, number>,
  ) {
    const client = settledClient(items) as unknown as {
      getPackageStatus: unknown;
    };
    client.getPackageStatus = mock(() =>
      Promise.resolve({
        name: "pkg",
        materializationSummary: { mode: "local", counts, hiddenItems, items },
      }),
    );
    return client as unknown as PublisherClient;
  }

  const servedItem = {
    name: "orders",
    kind: "materialize",
    tier: "storage",
    state: "built",
    serves: "serves",
  };

  test("materialize with wait exits 1 when an item off the published surface failed", async () => {
    const warn = spyOn(logger, "warn");
    try {
      const code = await materializationCommands.materialize(
        hiddenClient([servedItem], 2, { built: 2, failed: 1 }),
        "env",
        "pkg",
        { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
      );
      expect(code).toBe(1);
      expect(warn.mock.calls.map((c) => String(c[0])).join("\n")).toContain(
        "Materialization m1 built, but 1 item off the package's published surface failed to build",
      );
    } finally {
      warn.mockRestore();
    }
  });

  test("materialize with wait exits 1 when a named item failed in the run", async () => {
    const code = await materializationCommands.materialize(
      hiddenClient(
        [
          servedItem,
          {
            ...servedItem,
            name: "returns",
            state: "failed",
            serves: "live",
            reason: "build_failed",
          },
        ],
        0,
        { built: 1, failed: 1 },
      ),
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(1);
  });

  test("materialize with wait exits 0 when every hidden item built", async () => {
    const code = await materializationCommands.materialize(
      hiddenClient([servedItem], 2, { built: 3 }),
      "env",
      "pkg",
      { wait: true, pollIntervalMs: 1, timeoutMs: 1000 },
    );
    expect(code).toBe(0);
  });

  test("a hidden failure is not this run's when the run named its sources", async () => {
    // A run of named sources builds only those, so a hidden item's failed
    // state may be an earlier run's: warned, not the run's exit code.
    const code = await materializationCommands.materialize(
      hiddenClient([servedItem], 1, { built: 1, failed: 1 }),
      "env",
      "pkg",
      {
        wait: true,
        pollIntervalMs: 1,
        timeoutMs: 1000,
        sourceNames: ["orders"],
      },
    );
    expect(code).toBe(0);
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
