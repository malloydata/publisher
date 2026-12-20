// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BuildCancelledError } from "../domain/build_cancelled";
import { beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import {
   BadRequestError,
   EnvironmentNotFoundError,
   InvalidStateTransitionError,
   MaterializationConflictError,
   MaterializationNotFoundError,
} from "../../../errors";
import {
   BuildInstruction,
   LedgerEntry,
   MaterializationStatus,
} from "../domain/types";
import { DuplicateActiveMaterializationError } from "../../../storage/duckdb/MaterializationRepository";
import {
   makeBuildPlan,
   makeInstruction,
   makeMaterialization,
} from "../../../test_helpers/materialization_test_fixtures";
import {
   createMocks,
   setPackage,
   serviceWith,
} from "../../../test_helpers/materialization_service_harness";
import {
   type RunBuildOptions,
   type RunCollaborators,
} from "./materialization_service";
import { logger } from "../../../logger";
import { reportSourceBuilt } from "./run_telemetry";
import { resetMaterializationTelemetryForTesting } from "../../../materialization_metrics";
import { startMetricsHarness } from "../../../test_helpers/metrics_harness";
import { resetDeprecatedUsageMetricsForTest } from "../../../deprecated_usage_metrics";

/**
 * The run lifecycle of MaterializationService: create (auto-run and
 * orchestrated), queries, stop, the runBuild branches, background terminal
 * recording, and the state machine's transitions.
 */

describe("MaterializationService", () => {
   let ctx: ReturnType<typeof createMocks>;

   beforeEach(() => {
      ctx = createMocks();
   });

   describe("resolveEnvironmentId", () => {
      it("throws EnvironmentNotFoundError when the environment is missing", async () => {
         ctx.repository.getEnvironmentByName.resolves(null);
         await expect(
            ctx.service.listMaterializations("unknown", "pkg"),
         ).rejects.toThrow(EnvironmentNotFoundError);
      });
   });

   describe("queries", () => {
      it("lists materializations for a package", async () => {
         const rows = [
            makeMaterialization(),
            makeMaterialization({ id: "m2" }),
         ];
         ctx.repository.listMaterializations.resolves(rows);
         expect(
            await ctx.service.listMaterializations("my-env", "pkg"),
         ).toEqual(rows);
      });

      it("returns a specific materialization", async () => {
         const m = makeMaterialization();
         ctx.repository.getMaterializationById.resolves(m);
         expect(
            await ctx.service.getMaterialization("my-env", "pkg", "mat-1"),
         ).toEqual(m);
      });

      it("throws when the materialization is missing", async () => {
         ctx.repository.getMaterializationById.resolves(null);
         await expect(
            ctx.service.getMaterialization("my-env", "pkg", "nope"),
         ).rejects.toThrow(MaterializationNotFoundError);
      });

      it("throws when the materialization belongs to another package", async () => {
         ctx.repository.getMaterializationById.resolves(
            makeMaterialization({ packageName: "other" }),
         );
         await expect(
            ctx.service.getMaterialization("my-env", "pkg", "mat-1"),
         ).rejects.toThrow(MaterializationNotFoundError);
      });
   });

   describe("createMaterialization (auto-run)", () => {
      it("creates a PENDING record and persists options with mode=auto", async () => {
         ctx.repository.getActiveMaterialization.resolves(null);
         const pending = makeMaterialization({ status: "PENDING" });
         ctx.repository.createMaterialization.resolves(pending);

         const result = await ctx.service.createMaterialization(
            "my-env",
            "pkg",
            {
               forceRefresh: true,
               sourceNames: ["orders"],
            },
         );

         expect(result.status).toBe("PENDING");
         expect(ctx.repository.createMaterialization.firstCall.args).toEqual([
            "env-1",
            "pkg",
            "PENDING",
            {
               forceRefresh: true,
               // Recorded alongside forceRefresh, not folded into it: the history
               // has to show whether an incremental source rebuilt or advanced.
               reseed: false,
               sourceNames: ["orders"],
               mode: "auto",
               trigger: "on_demand",
            },
         ]);
      });

      // A plan that holds only omissions still declares tables (it lost
      // them, it did not plan nothing), so a name it cannot show is refused.
      it.each([
         [
            "an omitted source",
            {
               omittedSources: [
                  { sourceID: "lost@m.malloy", reason: "projection_failed" },
               ],
            },
         ],
         [
            "an omitted file",
            {
               omittedFiles: [
                  { file: "m.malloy", reason: "rollup_companion_failed" },
               ],
            },
         ],
      ])(
         "refuses an undeclared sourceName (400) when the plan holds only %s",
         async (_label, omissions) => {
            setPackage(ctx.environmentStore, {
               getBuildPlan: () =>
                  makeBuildPlan({
                     graphs: [],
                     sources: {},
                     ...omissions,
                  }),
            });
            await expect(
               ctx.service.createMaterialization("my-env", "pkg", {
                  sourceNames: ["ghost"],
               }),
            ).rejects.toThrow(BadRequestError);
            expect(ctx.repository.createMaterialization.called).toBe(false);
         },
      );

      it("defaults to auto mode in metadata", async () => {
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );

         await ctx.service.createMaterialization("my-env", "pkg", {});

         expect(ctx.repository.createMaterialization.firstCall.args[3]).toEqual(
            {
               forceRefresh: false,
               reseed: false,
               sourceNames: null,
               mode: "auto",
               trigger: "on_demand",
            },
         );
      });

      it("records trigger=SCHEDULER when the scheduler fires the run", async () => {
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );

         await ctx.service.createMaterialization("my-env", "pkg", {
            forceRefresh: true,
            trigger: "scheduler",
         });

         expect(
            ctx.repository.createMaterialization.firstCall.args[3],
         ).toMatchObject({ mode: "auto", trigger: "scheduler" });
      });

      it("rejects when an active materialization already exists", async () => {
         ctx.repository.getActiveMaterialization.resolves(
            makeMaterialization({
               id: "existing",
               status: "MANIFEST_ROWS_READY",
            }),
         );
         await expect(
            ctx.service.createMaterialization("my-env", "pkg"),
         ).rejects.toThrow(MaterializationConflictError);
      });

      it("translates a lost create race into a conflict", async () => {
         ctx.repository.getActiveMaterialization
            .onFirstCall()
            .resolves(null)
            .onSecondCall()
            .resolves(makeMaterialization({ id: "winner" }));
         ctx.repository.createMaterialization.rejects(
            new DuplicateActiveMaterializationError("env-1", "pkg"),
         );
         await expect(
            ctx.service.createMaterialization("my-env", "pkg"),
         ).rejects.toThrow(/winner/);
      });
   });

   describe("createMaterialization while its package retires", () => {
      it("cancels a run whose package's builds were aborted during its record's insert, and starts no build", async () => {
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         const pending = makeMaterialization({
            id: "m-slow",
            status: "PENDING",
         });
         let insert!: () => void;
         ctx.repository.createMaterialization.callsFake(
            () =>
               new Promise((resolve) => {
                  insert = () => resolve(pending);
               }),
         );
         let status = "PENDING" as MaterializationStatus;
         ctx.repository.getMaterializationById.callsFake(async () => ({
            ...pending,
            status,
         }));
         ctx.repository.updateMaterialization.callsFake(async (_id, update) => {
            status = (update.status as MaterializationStatus) ?? status;
            return { ...pending, ...update } as never;
         });

         const created = service.createMaterialization("my-env", "pkg");
         while (!ctx.repository.createMaterialization.called) {
            await new Promise((r) => setTimeout(r, 1));
         }
         // The package is deleted or unloaded while the record is written:
         // its abort waits for the create to settle.
         const retired = service.abortPackageRuns("my-env", "pkg", 5_000);
         insert();
         const result = await created;
         await retired;

         expect(result.status).toBe("CANCELLED");
         expect(status).toBe("CANCELLED");
         expect(runBuild.called).toBe(false);
      });

      it("cancels a run whose start waited on the package lock until a delete had removed the package", async () => {
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         const pending = makeMaterialization({
            id: "m-late",
            status: "PENDING",
         });
         ctx.repository.createMaterialization.resolves(pending);
         let status = "PENDING" as MaterializationStatus;
         ctx.repository.getMaterializationById.callsFake(async () => ({
            ...pending,
            status,
         }));
         ctx.repository.updateMaterialization.callsFake(async (_id, update) => {
            status = (update.status as MaterializationStatus) ?? status;
            return { ...pending, ...update } as never;
         });
         // The create found the package lock-free; its start queues on the
         // lock the delete holds, and runs once the package is gone.
         let loaded = true;
         let releaseLock!: () => void;
         const lockFree = new Promise<void>((resolve) => {
            releaseLock = resolve;
         });
         const environment = await (
            ctx.environmentStore.getEnvironment as sinon.SinonStub
         )();
         (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves({
            ...environment,
            hasLoadedPackage: () => loaded,
            withPackageLock: async (
               _name: string,
               fn: () => Promise<unknown>,
            ) => {
               await lockFree;
               return fn();
            },
         });

         // The delete's aborts ran before this create began, so they found
         // nothing to stop; it then removes the package while holding the
         // lock the create's start waits on.
         await service.abortPackageRuns("my-env", "pkg", 0);
         const created = service.createMaterialization("my-env", "pkg");
         await new Promise((r) => setTimeout(r, 5));
         loaded = false;
         releaseLock();
         const result = await created;

         expect(result.status).toBe("CANCELLED");
         expect(runBuild.called).toBe(false);
      });

      it("records FAILED as interrupted, not CANCELLED, a create the server's shutdown aborted during its record's insert", async () => {
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         const pending = makeMaterialization({
            id: "m-shutdown",
            status: "PENDING",
         });
         let insert!: () => void;
         ctx.repository.createMaterialization.callsFake(
            () =>
               new Promise((resolve) => {
                  insert = () => resolve(pending);
               }),
         );
         let status = "PENDING" as MaterializationStatus;
         ctx.repository.getMaterializationById.callsFake(async () => ({
            ...pending,
            status,
         }));
         ctx.repository.updateMaterialization.callsFake(async (_id, update) => {
            status = (update.status as MaterializationStatus) ?? status;
            return { ...pending, ...update } as never;
         });

         const created = service.createMaterialization("my-env", "pkg");
         while (!ctx.repository.createMaterialization.called) {
            await new Promise((r) => setTimeout(r, 1));
         }
         const stopped = service.stopRunsForShutdown({
            drainMs: 0,
            cancelMs: 5_000,
         });
         insert();
         const result = await created;
         await stopped;

         expect(result.status).toBe("FAILED");
         expect(result.error).toBe("Interrupted: the server shut down");
         expect(result.metadata).toMatchObject({
            errorCode: "RUN_INTERRUPTED",
            errorRetryable: true,
         });
         expect(runBuild.called).toBe(false);
      });

      it("keeps a create its package's retirement aborted CANCELLED when the shutdown follows", async () => {
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         const pending = makeMaterialization({
            id: "m-retired-then-shutdown",
            status: "PENDING",
         });
         let insert!: () => void;
         ctx.repository.createMaterialization.callsFake(
            () =>
               new Promise((resolve) => {
                  insert = () => resolve(pending);
               }),
         );
         let status = "PENDING" as MaterializationStatus;
         ctx.repository.getMaterializationById.callsFake(async () => ({
            ...pending,
            status,
         }));
         ctx.repository.updateMaterialization.callsFake(async (_id, update) => {
            status = (update.status as MaterializationStatus) ?? status;
            return { ...pending, ...update } as never;
         });

         const created = service.createMaterialization("my-env", "pkg");
         while (!ctx.repository.createMaterialization.called) {
            await new Promise((r) => setTimeout(r, 1));
         }
         const retired = service.abortPackageRuns("my-env", "pkg", 5_000);
         const stopped = service.stopRunsForShutdown({
            drainMs: 0,
            cancelMs: 5_000,
         });
         insert();
         const result = await created;
         await Promise.all([retired, stopped]);

         expect(result.status).toBe("CANCELLED");
         expect(runBuild.called).toBe(false);
      });

      it("starts the build when no abort lands during the insert", async () => {
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );
         const result = await service.createMaterialization("my-env", "pkg");
         expect(result.status).toBe("PENDING");
         expect(runBuild.calledOnce).toBe(true);
      });

      it("holds an unversioned package's build open until it settles, so a copy replaced meanwhile is kept for it", async () => {
         let finishBuild!: () => void;
         const runBuild = sinon
            .stub()
            .callsFake(
               () => new Promise<void>((resolve) => (finishBuild = resolve)),
            );
         const service = serviceWith(ctx, {
            runBuild: runBuild as unknown as RunCollaborators["runBuild"],
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );
         const release = sinon.stub();
         const registerUnversionedBuild = sinon.stub().returns(release);
         const environment = await (
            ctx.environmentStore.getEnvironment as sinon.SinonStub
         )();
         (ctx.environmentStore.getEnvironment as sinon.SinonStub).resolves({
            ...environment,
            registerUnversionedBuild,
         });

         await service.createMaterialization("my-env", "pkg");
         while (!runBuild.called) {
            await new Promise((r) => setTimeout(r, 1));
         }
         expect(registerUnversionedBuild.calledOnceWith("pkg")).toBe(true);
         expect(release.called).toBe(false);
         finishBuild();
         while (!release.called) {
            await new Promise((r) => setTimeout(r, 1));
         }
         expect(release.calledOnce).toBe(true);
      });
   });

   describe("createMaterialization (orchestrated)", () => {
      it("creates a PENDING record with mode=orchestrated for valid instructions", async () => {
         setPackage(ctx.environmentStore, {
            getBuildPlan: () => makeBuildPlan(),
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );

         const result = await ctx.service.createMaterialization(
            "my-env",
            "pkg",
            { buildInstructions: [makeInstruction()] },
         );

         expect(result.status).toBe("PENDING");
         expect(
            ctx.repository.createMaterialization.firstCall.args[3],
         ).toMatchObject({ mode: "orchestrated" });
      });

      it("takes the ledger from the caller only when the caller is instructing", async () => {
         setPackage(ctx.environmentStore, {
            getBuildPlan: () => makeBuildPlan(),
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, {
            runBuild,
         });

         // An EMPTY ledger is meaningful — "I own the ledger and nothing is
         // recorded" — and must survive to the run rather than degrade to
         // "use the local store".
         await service.createMaterialization("my-env", "pkg", {
            buildInstructions: [makeInstruction()],
            ledger: [],
         });
         expect(runBuild.firstCall.args[3].ledger).toEqual([]);

         // An auto-run has no caller to take a ledger from, so it is clamped
         // rather than trusted: taking one would replace the local store the
         // auto-run depends on.
         await service.createMaterialization("my-env", "pkg", {
            ledger: [],
         });
         expect(runBuild.secondCall.args[3].ledger).toBeUndefined();
      });

      it("rejects instructions referencing an unknown sourceEntityId before creating", async () => {
         setPackage(ctx.environmentStore, {
            getBuildPlan: () => makeBuildPlan(),
         });
         await expect(
            ctx.service.createMaterialization("my-env", "pkg", {
               buildInstructions: [
                  makeInstruction({ sourceEntityId: "ghost" }),
               ],
            }),
         ).rejects.toThrow(BadRequestError);
         expect(ctx.repository.createMaterialization.called).toBe(false);
      });

      it("builds a managed connection's stored table in the connection, warning once per lineage and recording the ignored destination", async () => {
         setPackage(ctx.environmentStore, {
            getBuildPlan: () => makeBuildPlan(),
         });
         const getEnvironment = ctx.environmentStore
            .getEnvironment as sinon.SinonStub;
         const environment = await getEnvironment();
         getEnvironment.resolves({
            ...environment,
            getApiConnection: () => ({
               name: "duckdb",
               type: "ducklake",
               managed: true,
            }),
         });
         ctx.repository.getActiveMaterialization.resolves(null);
         ctx.repository.createMaterialization.resolves(
            makeMaterialization({ status: "PENDING" }),
         );
         const runBuild = sinon.stub().resolves();
         const service = serviceWith(ctx, { runBuild });
         resetDeprecatedUsageMetricsForTest();
         const warn = sinon.spy(logger, "warn");
         try {
            const instruction = makeInstruction({ destination: "lake" });
            for (let i = 0; i < 2; i++) {
               await service.createMaterialization("my-env", "pkg", {
                  buildInstructions: [instruction],
               });
            }
            // Built as before, with no destination.
            expect(
               (runBuild.firstCall.args[3] as RunBuildOptions)
                  .buildInstructions?.[0],
            ).not.toHaveProperty("destination");
            const code = "deprecated-build-instruction-destination";
            const warned = warn
               .getCalls()
               .filter(
                  (c) =>
                     ((c.args as unknown[])[1] as { code?: string } | undefined)
                        ?.code === code,
               );
            expect(warned).toHaveLength(1);
            expect(String((warned[0].args as unknown[])[0])).toContain(
               "Deprecated in 0.26.0, refusal (400) planned for 0.28.0: omit destination for a stored table",
            );
            for (const call of [0, 1]) {
               const metadata = ctx.repository.createMaterialization.getCall(
                  call,
               ).args[3] as { deprecations?: { code: string }[] };
               expect(metadata.deprecations?.map((d) => d.code)).toEqual([
                  code,
               ]);
            }
         } finally {
            warn.restore();
            resetDeprecatedUsageMetricsForTest();
         }
      });

      it("rejects SNAPSHOT realization", async () => {
         setPackage(ctx.environmentStore, {
            getBuildPlan: () => makeBuildPlan(),
         });
         await expect(
            ctx.service.createMaterialization("my-env", "pkg", {
               buildInstructions: [
                  makeInstruction({ realization: "SNAPSHOT" }),
               ],
            }),
         ).rejects.toThrow(BadRequestError);
      });

      it("rejects buildInstructions when the package has no persist sources", async () => {
         setPackage(ctx.environmentStore, { getBuildPlan: () => null });
         await expect(
            ctx.service.createMaterialization("my-env", "pkg", {
               buildInstructions: [makeInstruction()],
            }),
         ).rejects.toThrow(BadRequestError);
      });

      // A supplied ledger is validated at CREATE time, per the API contract
      // that an invalid entry is a 400 rather than a quiet rebuild — and the
      // sourceEntityId case is checked here precisely because it fires in
      // ordinary operation (a publish or rollback moves the address), where a
      // synchronous, actionable rejection beats a failed background run.
      describe("with a supplied ledger", () => {
         /** A plan whose one source declares incremental refresh. */
         const incrementalPlan = () =>
            makeBuildPlan({
               sources: {
                  "orders@m.malloy": {
                     name: "orders",
                     sourceID: "orders@m.malloy",
                     connectionName: "duckdb",
                     dialect: "duckdb",
                     sourceEntityId: "build-orders",
                     sql: "SELECT 1",
                     columns: [],
                     refresh: "incremental",
                  },
               },
            });

         /** A ledger entry matching {@link makeInstruction}'s target table. */
         const entry = (overrides: Partial<LedgerEntry> = {}): LedgerEntry => ({
            connectionName: "duckdb",
            physicalTableName: '"orders_v1"',
            coveredThrough: "2024-06-20",
            coveredThroughType: "date",
            watermark: "order_date",
            strategy: "range_replace",
            sourceEntityId: "build-orders",
            addressScheme: "publisher-stored/1",
            ...overrides,
         });

         /** The last create's runBuild, which the run starts in the background. */
         let lastRunBuild: sinon.SinonStub = sinon.stub();
         /** The options the last create's run started with. */
         async function runOptions(): Promise<{
            ledger?: LedgerEntry[];
            malformedLedger?: unknown[];
         }> {
            const deadline = Date.now() + 5_000;
            while (!lastRunBuild.called) {
               if (Date.now() > deadline)
                  throw new Error("the run never started");
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            return lastRunBuild.firstCall.args[3];
         }

         function creating(options: {
            ledger: LedgerEntry[];
            reseed?: boolean;
            instruction?: BuildInstruction;
            plan?: () => ReturnType<typeof makeBuildPlan>;
            referenceManifest?: Record<string, unknown>[];
         }) {
            setPackage(ctx.environmentStore, {
               getBuildPlan: options.plan ?? incrementalPlan,
            });
            ctx.repository.getActiveMaterialization.resolves(null);
            ctx.repository.createMaterialization.resolves(
               makeMaterialization({ status: "PENDING" }),
            );
            const runBuild = sinon.stub().resolves();
            lastRunBuild = runBuild;
            return serviceWith(ctx, {
               runBuild,
            }).createMaterialization("my-env", "pkg", {
               buildInstructions: [options.instruction ?? makeInstruction()],
               ledger: options.ledger,
               ...(options.referenceManifest
                  ? { referenceManifest: options.referenceManifest as never }
                  : {}),
               ...(options.reseed === undefined
                  ? {}
                  : { reseed: options.reseed }),
            });
         }

         it("accepts an entry that matches the plan", async () => {
            const created = await creating({ ledger: [entry()] });
            expect(created.status).toBe("PENDING");
         });

         it("drops an entry naming a table this run does not instruct, and runs", async () => {
            const created = await creating({
               ledger: [entry({ physicalTableName: '"other_table"' }), entry()],
            });
            expect(created.status).toBe("PENDING");
            const run = await runOptions();
            expect(run.ledger).toEqual([entry()]);
            // Nothing this run builds seeds for it.
            expect(run.malformedLedger).toBeUndefined();
         });

         it("rejects an entry naming a storage destination", async () => {
            // A stored table builds only in its source's own connection, so a
            // boundary measured in a destination describes no table this run
            // writes.
            await expect(
               creating({
                  ledger: [
                     entry({ storageDestinationName: "some_other_lake" }),
                  ],
               }),
            ).rejects.toThrow(
               "Ledger entry for table '\"orders_v1\"' names storageDestinationName 'some_other_lake', which is retired: a stored table builds only in its source's own connection.",
            );
            expect(ctx.repository.createMaterialization.called).toBe(false);
         });

         it("rejects an entry naming a storage destination on a run of extracts alone", async () => {
            // A run of extracts alone skips the build plan's checks, so the
            // retired field is refused before the split, never carried past.
            const address = "orders__x0123456789abcdef";
            setPackage(ctx.environmentStore, {
               getBuildPlan: () => null,
               getExtractPlan: () => [
                  {
                     sourceEntityId: address,
                     sourceID: "orders_extract@a.malloy",
                     target: "credible.orders",
                     connection: "credible",
                     address,
                     queryName: "orders_extract",
                     modelPath: "a.malloy",
                     line: 3,
                     destination: { name: "credible", schema: "extracts" },
                     originConnection: "duckdb",
                     originDialect: "duckdb",
                     sql: "SELECT 1",
                     columns: [{ name: "id", type: "number" }],
                     upstreams: [],
                     upstreamAddresses: {},
                     exactCompare: [],
                  },
               ],
            });
            ctx.repository.getActiveMaterialization.resolves(null);
            ctx.repository.createMaterialization.resolves(
               makeMaterialization({ status: "PENDING" }),
            );
            await expect(
               serviceWith(ctx, {
                  runBuild: sinon.stub().resolves(),
               }).createMaterialization("my-env", "pkg", {
                  buildInstructions: [
                     {
                        sourceEntityId: address,
                        materializedTableId: "m1",
                        physicalTableName: `${address}__g1`,
                        destination: "credible",
                        extract: { generation: 1 },
                     } as BuildInstruction,
                  ],
                  ledger: [
                     entry({
                        physicalTableName: `${address}__g1`,
                        storageDestinationName: "credible",
                     }),
                  ],
               }),
            ).rejects.toThrow(
               `Ledger entry for table '${address}__g1' names storageDestinationName 'credible', which is retired: a stored table builds only in its source's own connection.`,
            );
            expect(ctx.repository.createMaterialization.called).toBe(false);
         });

         it("accepts, warns once per lineage, counts and records an extract's instruction that names its generation only as the deprecated extract.generation", async () => {
            const address = "orders__x0123456789abcdef";
            setPackage(ctx.environmentStore, {
               getBuildPlan: () => null,
               getExtractPlan: () => [
                  {
                     sourceEntityId: address,
                     sourceID: "orders_extract@a.malloy",
                     target: "credible.orders",
                     connection: "credible",
                     address,
                     queryName: "orders_extract",
                     modelPath: "a.malloy",
                     line: 3,
                     destination: { name: "credible", schema: "extracts" },
                     originConnection: "duckdb",
                     originDialect: "duckdb",
                     sql: "SELECT 1",
                     columns: [{ name: "id", type: "number" }],
                     upstreams: [],
                     upstreamAddresses: {},
                     exactCompare: [],
                  },
               ],
            });
            ctx.repository.getActiveMaterialization.resolves(null);
            ctx.repository.createMaterialization.resolves(
               makeMaterialization({ status: "PENDING" }),
            );
            const harness = await startMetricsHarness();
            resetDeprecatedUsageMetricsForTest();
            const warn = sinon.spy(logger, "warn");
            const args = (c: sinon.SinonSpyCall) => c.args as unknown[];
            const deprecation = `An extract's build instruction for '${address}' names its generation as extract.generation. Deprecated in 0.26.0, refusal (400) planned for 0.28.0: send BuildInstruction.generation`;
            // The log line is fixed text, its subject in the fields; the
            // run's metadata carries the message naming the instruction.
            const logged =
               "An extract's build instruction names its generation as extract.generation. Deprecated in 0.26.0, refusal (400) planned for 0.28.0: send BuildInstruction.generation";
            try {
               const create = (generation: Partial<BuildInstruction>) =>
                  serviceWith(ctx, {
                     runBuild: sinon.stub().resolves(),
                  }).createMaterialization("my-env", "pkg", {
                     buildInstructions: [
                        {
                           sourceEntityId: address,
                           materializedTableId: "m1",
                           physicalTableName: `${address}__g1`,
                           destination: "credible",
                           ...generation,
                        } as BuildInstruction,
                     ],
                  });
               const metadataOf = (call: number) =>
                  ctx.repository.createMaterialization.getCall(call)
                     .args[3] as Record<string, unknown>;
               // The top-level field, alone or beside an equal alias: no warning.
               await create({ generation: 1 });
               await create({ generation: 1, extract: { generation: 1 } });
               expect(
                  warn.getCalls().filter((c) => args(c)[0] === logged),
               ).toHaveLength(0);
               expect(metadataOf(1)).not.toHaveProperty("deprecations");
               expect(
                  await harness.collectCounter(
                     "publisher_deprecated_usage_total",
                     { feature: "extract_generation" },
                  ),
               ).toBe(0);
               // The alias alone, twice: built as before, warned once for
               // the lineage, counted twice, and recorded on each run.
               await create({ extract: { generation: 1 } });
               await create({ extract: { generation: 1 } });
               expect(
                  warn
                     .getCalls()
                     .filter((c) => args(c)[0] === logged)
                     .map((c) => args(c)[1]),
               ).toEqual([
                  {
                     code: "deprecated-extract-generation-alias",
                     packageName: "pkg",
                     sourceEntityId: address,
                  },
               ]);
               expect(
                  await harness.collectCounter(
                     "publisher_deprecated_usage_total",
                     { feature: "extract_generation" },
                  ),
               ).toBe(2);
               for (const call of [2, 3]) {
                  expect(metadataOf(call).deprecations).toEqual([
                     {
                        code: "deprecated-extract-generation-alias",
                        sourceEntityId: address,
                        message: deprecation,
                     },
                  ]);
               }
            } finally {
               warn.restore();
               resetDeprecatedUsageMetricsForTest();
               await harness.shutdown();
            }
         });

         it("rejects a manifest reference naming a storage destination", async () => {
            await expect(
               creating({
                  ledger: [entry()],
                  referenceManifest: [
                     {
                        sourceEntityId: "build-up",
                        physicalTableName: "up_v1",
                        connectionName: "duckdb",
                        storageDestinationName: "lake",
                     },
                  ],
               }),
            ).rejects.toThrow(
               "Manifest reference for 'build-up' names storageDestinationName 'lake', which is retired: a stored table lives only in its source's own connection.",
            );
            expect(ctx.repository.createMaterialization.called).toBe(false);
         });

         it("drops an entry naming another table of the same definition, and its source seeds under table_renamed", async () => {
            const created = await creating({
               ledger: [entry({ physicalTableName: '"orders_v0"' })],
            });
            expect(created.status).toBe("PENDING");
            const run = await runOptions();
            expect(run.ledger).toEqual([]);
            expect(run.malformedLedger).toEqual([
               {
                  physicalTableName: '"orders_v1"',
                  connectionName: "duckdb",
                  defect: expect.stringContaining("do not build"),
                  reasonCode: "table_renamed",
               },
            ]);
         });

         it("drops an entry measured under a different source definition, and its source seeds", async () => {
            // The publish/rollback case: the caller echoed faithfully, but the
            // instructing version's address moved. One stale entry must not
            // wedge every build of the package: the run goes on, and that
            // source rebuilds in full under lineage_changed.
            const created = await creating({
               ledger: [entry({ sourceEntityId: "an-older-address" })],
            });
            expect(created.status).toBe("PENDING");
            expect(ctx.repository.createMaterialization.called).toBe(true);
            const run = await runOptions();
            expect(run.ledger).toEqual([]);
            expect(run.malformedLedger).toEqual([
               {
                  physicalTableName: '"orders_v1"',
                  connectionName: "duckdb",
                  defect: expect.stringContaining("different definition"),
                  reasonCode: "lineage_changed",
               },
            ]);
         });

         it("drops an entry for a source that is not incremental, and runs", async () => {
            const created = await creating({
               ledger: [entry()],
               plan: () => makeBuildPlan(),
            });
            expect(created.status).toBe("PENDING");
            expect((await runOptions()).ledger).toEqual([]);
         });

         it("rejects a ledger naming the same table twice", async () => {
            await expect(
               creating({ ledger: [entry(), entry()] }),
            ).rejects.toThrow(/more than once/);
         });

         it("ignores an invalid entry for a source being reseeded", async () => {
            // `reseed` is the documented recovery from the rejections above, so
            // it must not itself trip them — run-level or per-instruction.
            const stale = entry({ sourceEntityId: "an-older-address" });
            expect(
               (await creating({ ledger: [stale], reseed: true })).status,
            ).toBe("PENDING");
            expect(
               (
                  await creating({
                     ledger: [stale],
                     instruction: makeInstruction({ reseed: true }),
                  })
               ).status,
            ).toBe("PENDING");
         });
      });
   });

   describe("stopMaterialization", () => {
      const cancellable = ["PENDING", "MANIFEST_ROWS_READY"] as const;

      for (const status of cancellable) {
         it(`cancels a ${status} materialization`, async () => {
            ctx.repository.getMaterializationById.resolves(
               makeMaterialization({ status }),
            );
            ctx.repository.updateMaterialization.resolves(
               makeMaterialization({ status: "CANCELLED" }),
            );
            const result = await ctx.service.stopMaterialization(
               "my-env",
               "pkg",
               "mat-1",
            );
            expect(result.status).toBe("CANCELLED");
         });
      }

      const terminal = ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"] as const;
      for (const status of terminal) {
         it(`rejects stopping a ${status} materialization`, async () => {
            ctx.repository.getMaterializationById.resolves(
               makeMaterialization({ status }),
            );
            await expect(
               ctx.service.stopMaterialization("my-env", "pkg", "mat-1"),
            ).rejects.toThrow(InvalidStateTransitionError);
         });
      }
   });
});

describe("stopMaterialization (in-flight)", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   it("aborts a running build cooperatively without forcing a transition", async () => {
      ctx.repository.getMaterializationById.resolves(
         makeMaterialization({ status: "MANIFEST_ROWS_READY" }),
      );
      const controller = new AbortController();
      (
         ctx.service as unknown as {
            runningAbortControllers: Map<string, AbortController>;
         }
      ).runningAbortControllers.set("mat-1", controller);

      const result = await ctx.service.stopMaterialization(
         "my-env",
         "pkg",
         "mat-1",
      );

      expect(controller.signal.aborted).toBe(true);
      // The background run records the terminal state; stop must not also write.
      expect(ctx.repository.updateMaterialization.called).toBe(false);
      expect(result.status).toBe("MANIFEST_ROWS_READY");
   });
});

describe("runBuild (branch behavior)", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   // Exercise runBuild's orchestration in isolation: the build engine and
   // manifest commit are stubbed so the test asserts which instructions flow
   // through and whether the manifest is auto-loaded, not how a source is built.
   type RunBuildInternals = {
      executeInstructedBuild: sinon.SinonStub;
      commitManifest: sinon.SinonStub;
      autoLoadManifest: sinon.SinonStub;
      runBuild: (
         id: string,
         env: string,
         pkg: string,
         opts: {
            sourceNames: string[] | undefined;
            forceRefresh: boolean;
            buildInstructions: BuildInstruction[] | undefined;
            referenceManifest?:
               | {
                    sourceEntityId: string;
                    physicalTableName: string;
                    connectionName?: string;
                 }[]
               | undefined;
            trigger?: "on_demand" | "scheduler";
         },
         signal: AbortSignal,
      ) => Promise<void>;
   };

   function stubEngine(
      extra: Partial<RunCollaborators> = {},
   ): RunBuildInternals {
      // As the build writes it: at its instruction's generation.
      const entries = {
         "build-orders": {
            sourceEntityId: "build-orders",
            physicalTableName: '"orders_v1"',
            connectionName: "duckdb",
            generation: 1,
         },
      };
      const stubs = {
         executeInstructedBuild: sinon
            .stub()
            .resolves({ entries, failures: {}, sourcesRefused: 0 }),
         commitManifest: sinon.stub().resolves(),
         autoLoadManifest: sinon.stub().resolves(),
      };
      const service = serviceWith(ctx, {
         ...stubs,
         ...extra,
      });
      return {
         ...stubs,
         runBuild: (id, env, pkg, opts, signal) =>
            service.collaborators.runBuild(
               id,
               env,
               pkg,
               opts as RunBuildOptions,
               signal,
            ),
      };
   }

   it("orchestrated: builds caller instructions and does not auto-load", async () => {
      const svc = stubEngine();
      const instructions = [makeInstruction()];

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: false,
            buildInstructions: instructions,
         },
         new AbortController().signal,
      );

      expect(svc.executeInstructedBuild.calledOnce).toBe(true);
      // Caller instructions pass straight through; nothing is carried/reused.
      // (arg[1] is the environment; instructions are arg[2], seed entries arg[3].)
      expect(svc.executeInstructedBuild.firstCall.args[0].instructions).toEqual(
         instructions,
      );
      expect(svc.executeInstructedBuild.firstCall.args[0].seedEntries).toEqual(
         {},
      );
      // The manifest is committed with both collections: entries (arg 1) and
      // failures (arg 2), metadata last. Pinned positionally because these are
      // sinon args -- asserting the metadata alone would keep passing if a later
      // signature change fed the wrong collection into the persisted manifest.
      expect(svc.commitManifest.firstCall.args[2]).toEqual({});
      expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
         mode: "orchestrated",
         sourcesBuilt: 1,
         sourcesReused: 0,
      });
      expect(svc.commitManifest.firstCall.args[3]).not.toHaveProperty(
         "sourcesRefused",
      );
      // Orchestrated leaves distribution to the caller.
      expect(svc.autoLoadManifest.called).toBe(false);
   });

   it("orchestrated: seeds the build from referenceManifest, always strict", async () => {
      const svc = stubEngine();
      const instructions = [makeInstruction()];

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: false,
            buildInstructions: instructions,
            referenceManifest: [
               {
                  sourceEntityId: "up-1",
                  physicalTableName: "upstream_tbl",
                  connectionName: "sf",
               },
            ],
         },
         new AbortController().signal,
      );

      // The reference manifest becomes the seed (carried) entries so a
      // downstream build resolves its upstream to the existing physical table.
      // arg[1] is environment (the storage build session), so the seed
      // (carried) entries are arg[3]. connectionName is carried through so the
      // seed can be quoted for the upstream's dialect (see quoteSeedTablePath).
      expect(svc.executeInstructedBuild.firstCall.args[0].seedEntries).toEqual({
         "up-1": {
            sourceEntityId: "up-1",
            physicalTableName: "upstream_tbl",
            connectionName: "sf",
         },
      });
      // Reused upstreams are counted as carried, not built.
      expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
         mode: "orchestrated",
         sourcesBuilt: 1,
         sourcesReused: 1,
      });
      // The host distributes an orchestrated manifest: nothing is loaded.
      expect(svc.commitManifest.firstCall.args[4]).toBeUndefined();
   });

   it("auto-run: derives instructions and auto-loads the manifest", async () => {
      const svc = stubEngine();

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: true,
            buildInstructions: undefined,
         },
         new AbortController().signal,
      );

      expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
         mode: "auto",
      });
      // Auto-run owns distribution: it loads the fresh manifest into the
      // models, inside the commit, before the run reports MANIFEST_FILE_READY.
      expect(svc.autoLoadManifest.called).toBe(false);
      const serve = svc.commitManifest.firstCall.args[4] as (
         finish: () => Promise<void>,
      ) => unknown;
      expect(typeof serve).toBe("function");
      await serve(async () => {});
      expect(svc.autoLoadManifest.calledOnce).toBe(true);
   });

   it("auto-run: a stop that lands while the manifest loads does not cut it short, and the run says so", async () => {
      const svc = stubEngine();
      svc.autoLoadManifest.callsFake(async (...args: unknown[]) => {
         const finish = args[4] as (s: {
            metadata: Record<string, unknown>;
         }) => Promise<void>;
         await finish({ metadata: { autoLoad: "loaded" } });
      });
      const controller = new AbortController();
      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: true,
            buildInstructions: undefined,
         },
         controller.signal,
      );
      const serve = svc.commitManifest.firstCall.args[4] as (
         finish: (s: { metadata: Record<string, unknown> }) => Promise<void>,
      ) => Promise<void>;
      // The stop lands during the load.
      controller.abort();
      const finished: { metadata: Record<string, unknown> }[] = [];
      await serve(async (served) => {
         finished.push(served);
      });
      expect(finished).toEqual([
         { metadata: { autoLoad: "loaded", stopIgnored: true } },
      ]);
   });

   it("records auto-run's refused sources in the run metadata, not on the manifest", async () => {
      // A refused source binds no table, and the manifest is what a
      // strict-schema caller parses, so the list rides the free-form metadata.
      const refused = {
         gated: {
            name: "gated",
            sourceID: "gated",
            tier: "storage",
            reason: "given",
            message: "Source 'gated' cannot be materialized",
         },
      };
      const svc = stubEngine({
         deriveSelfInstructions: sinon.stub().returns({
            instructions: [makeInstruction()],
            carried: {},
            refused,
         }),
      });

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: true,
            buildInstructions: undefined,
         },
         new AbortController().signal,
      );

      expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
         sourcesBuilt: 1,
         sourcesRefused: 1,
         refusedSources: refused,
      });
      // Named in the error of a run whose every instructed source failed.
      expect(
         svc.executeInstructedBuild.firstCall.args[0].priorRefusals,
      ).toEqual([refused.gated]);
   });

   it("counts auto-run's refusals and carried sources once each, between run.started and run.finished", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      const info = sinon.stub(logger, "info");
      try {
         const svc = stubEngine({
            deriveSelfInstructions: sinon.stub().returns({
               instructions: [makeInstruction()],
               carried: {
                  "carried-1": {
                     sourceEntityId: "carried-1",
                     physicalTableName: "carried_t",
                     connectionName: "duckdb",
                  },
               },
               refused: {
                  gated: {
                     name: "gated",
                     sourceID: "gated",
                     tier: "database",
                     reason: "given",
                     message: "Source 'gated' cannot be materialized",
                  },
               },
            }),
         });

         await svc.runBuild(
            "mat-1",
            "my-env",
            "pkg",
            {
               sourceNames: undefined,
               forceRefresh: true,
               buildInstructions: undefined,
               trigger: "scheduler",
            },
            new AbortController().signal,
         );

         expect(
            await harness.collectAttributes(
               "publisher_materialization_build_total",
            ),
         ).toEqual([
            {
               kind: "persist",
               tier: "database",
               outcome: "refused",
               failure_class: "none",
            },
            {
               kind: "persist",
               tier: "database",
               outcome: "reused",
               failure_class: "none",
            },
         ]);
         expect(
            await harness.collectCounter(
               "publisher_materialization_build_total",
            ),
         ).toBe(2);
         const events = info.getCalls().map((c) => c.args as unknown[]);
         expect(events[0][0]).toBe("materialization.run.started");
         expect(events[0][1]).toMatchObject({
            runId: "mat-1",
            mode: "auto",
            trigger: "schedule",
            sourceCount: 1,
         });
         const finished = events.find(
            (e) => e[0] === "materialization.run.finished",
         );
         // The build loop is stubbed, so only the run's own counts appear.
         expect(finished?.[1]).toMatchObject({
            runId: "mat-1",
            outcome: "success",
            reused: 1,
            refused: 1,
         });
      } finally {
         info.restore();
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("counts a source the run rebuilt once, as built, when the host also supplied it by reference", async () => {
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const svc = stubEngine();
         // The build loop (stubbed) builds the instructed address and counts
         // it; the host's reference names the same address.
         svc.executeInstructedBuild.callsFake(async () => {
            reportSourceBuilt(
               {
                  kind: "persist",
                  tier: "database",
                  sourceEntityId: "build-orders",
                  sourceName: "orders",
               },
               {},
            );
            return {
               entries: {
                  "build-orders": {
                     sourceEntityId: "build-orders",
                     physicalTableName: '"orders_v2"',
                     connectionName: "duckdb",
                  },
               },
               failures: {},
               sourcesRefused: 0,
            };
         });

         await svc.runBuild(
            "mat-1",
            "my-env",
            "pkg",
            {
               sourceNames: undefined,
               forceRefresh: false,
               buildInstructions: [makeInstruction()],
               referenceManifest: [
                  {
                     sourceEntityId: "build-orders",
                     physicalTableName: '"orders_v1"',
                     connectionName: "duckdb",
                  },
               ],
            },
            new AbortController().signal,
         );

         expect(
            await harness.collectAttributes(
               "publisher_materialization_build_total",
            ),
         ).toEqual([
            {
               kind: "persist",
               tier: "database",
               outcome: "built",
               failure_class: "none",
            },
         ]);
         expect(
            await harness.collectCounter(
               "publisher_materialization_build_total",
            ),
         ).toBe(1);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   it("counts an orchestrated refusal in the metadata, and lists it only in failures", async () => {
      const svc = stubEngine();
      svc.executeInstructedBuild.resolves({
         entries: {
            "build-orders": {
               sourceEntityId: "build-orders",
               physicalTableName: '"orders_v1"',
               connectionName: "duckdb",
            },
         },
         failures: {
            gated: {
               sourceEntityId: "gated",
               sourceName: "gated",
               reason: "Source 'gated' cannot be materialized",
            },
         },
         sourcesRefused: 1,
      });

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: false,
            buildInstructions: [makeInstruction()],
         },
         new AbortController().signal,
      );

      expect(svc.commitManifest.firstCall.args[2]).toHaveProperty("gated");
      expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
         sourcesRefused: 1,
      });
      expect(svc.commitManifest.firstCall.args[3]).not.toHaveProperty(
         "refusedSources",
      );
   });

   it("names the package's files package-relative in every message the run records", async () => {
      // The harness's package lives at /test; a compile error names its file
      // by the URL the compiler loaded it from.
      const svc = stubEngine();
      const where =
         "FILE: file:///test/sub/m.malloy\nline 3: 'x' is not defined";
      svc.executeInstructedBuild.resolves({
         entries: {
            "build-orders": {
               sourceEntityId: "build-orders",
               physicalTableName: '"orders_v1"',
               connectionName: "duckdb",
            },
         },
         failures: {
            other: {
               sourceEntityId: "other",
               reason: "Failed to materialize source 'other': /test/m.malloy",
            },
            third: {
               sourceEntityId: "third",
               reason: `could not compile: ${where}`,
            },
         },
         sourcesRefused: 1,
         refusalsInFailures: 0,
         refusedSources: {
            gated: {
               name: "gated",
               sourceID: "gated",
               tier: "storage",
               reason: "authorize",
               message:
                  "Source 'gated' in /test/m.malloy cannot be materialized",
            },
         },
      });

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: false,
            buildInstructions: [makeInstruction()],
         },
         new AbortController().signal,
      );

      const [, , failures, metadata] = svc.commitManifest.firstCall.args as [
         string,
         unknown,
         Record<string, { reason: string }>,
         { refusedSources: Record<string, { message: string }> },
      ];
      expect(failures.third.reason).toBe(
         "could not compile: FILE: sub/m.malloy\nline 3: 'x' is not defined",
      );
      expect(failures.other.reason).toBe(
         "Failed to materialize source 'other': m.malloy",
      );
      expect(metadata.refusedSources.gated.message).toBe(
         "Source 'gated' in m.malloy cannot be materialized",
      );
   });

   it("names the package's files package-relative in a whole run's failure", async () => {
      const svc = stubEngine();
      svc.executeInstructedBuild.rejects(
         new Error("did not compile: FILE: /test/m.malloy line 1"),
      );
      const err = await svc
         .runBuild(
            "mat-1",
            "my-env",
            "pkg",
            {
               sourceNames: undefined,
               forceRefresh: false,
               buildInstructions: [makeInstruction()],
            },
            new AbortController().signal,
         )
         .catch((e: unknown) => e);
      expect((err as Error).message).toBe(
         "did not compile: FILE: m.malloy line 1",
      );
   });

   it("lists an orchestrated refusal beside a built table in refusedSources, and meters the run a success", async () => {
      // ms2data/service#7078, storage=: a refused source on an address an
      // eligible sibling built is not in `failures` (the table stands), so the
      // run's free-form metadata is the only place it is named.
      const harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
      try {
         const svc = stubEngine();
         const refused = {
            name: "gated",
            sourceID: "gated",
            tier: "storage",
            reason: "authorize",
            message: "Source 'gated' cannot be materialized",
         };
         svc.executeInstructedBuild.resolves({
            entries: {
               "build-orders": {
                  sourceEntityId: "build-orders",
                  physicalTableName: '"orders_v1"',
                  connectionName: "duckdb",
                  generation: 1,
               },
            },
            failures: {},
            sourcesRefused: 1,
            refusalsInFailures: 0,
            refusedSources: { gated: refused },
         });

         await svc.runBuild(
            "mat-1",
            "my-env",
            "pkg",
            {
               sourceNames: undefined,
               forceRefresh: false,
               buildInstructions: [makeInstruction()],
            },
            new AbortController().signal,
         );

         expect(svc.commitManifest.firstCall.args[2]).toEqual({});
         expect(svc.commitManifest.firstCall.args[3]).toMatchObject({
            mode: "orchestrated",
            sourcesBuilt: 1,
            sourcesRefused: 1,
            refusedSources: { gated: refused },
         });
         // The run is a success, not partial: the refusal is not a loss.
         expect(
            await harness.collectCounter(
               "publisher_materialization_runs_total",
               {
                  mode: "orchestrated",
                  outcome: "success",
               },
            ),
         ).toBe(1);
         // Each instructed source is counted once, by the build loop (stubbed
         // here); the run adds nothing for them on top.
         expect(
            await harness.collectCounter(
               "publisher_materialization_build_total",
            ),
         ).toBe(0);
      } finally {
         resetMaterializationTelemetryForTesting();
         await harness.shutdown();
      }
   });

   // What the incremental context is told to do comes from `reseed` ALONE.
   // forceRefresh is a different question — whether skip-if-unchanged is
   // defeated — and an incremental source is exempt from that anyway, so it has
   // nothing to say about how one is built.
   async function contextArgsFor(
      opts: Partial<{
         forceRefresh: boolean;
         reseed: boolean;
         trigger: "on_demand" | "scheduler";
         buildInstructions: unknown[];
         ledger: unknown[];
      }>,
   ): Promise<{ reseed: boolean; ledger?: unknown[] }> {
      const contextSpy = sinon.stub().returns(undefined);
      const svc = stubEngine({ incrementalRunContext: contextSpy });

      await svc.runBuild(
         "mat-1",
         "my-env",
         "pkg",
         {
            sourceNames: undefined,
            forceRefresh: false,
            reseed: false,
            buildInstructions: undefined,
            trigger: "on_demand",
            ...opts,
         } as unknown as Parameters<typeof svc.runBuild>[3],
         new AbortController().signal,
      );

      expect(contextSpy.calledOnce).toBe(true);
      return contextSpy.firstCall.args[1] as {
         reseed: boolean;
         ledger?: unknown[];
      };
   }

   it("hands the run the caller's ledger, or none, verbatim", async () => {
      // Absent means "read the local store", for every caller that predates the
      // field and any mid-upgrade fleet — which is what makes it additive.
      expect((await contextArgsFor({})).ledger).toBeUndefined();
      expect(
         (await contextArgsFor({ buildInstructions: [{ generation: 1 }] }))
            .ledger,
      ).toBeUndefined();
      // Present — even empty — means the caller owns it for this run.
      expect(
         (
            await contextArgsFor({
               buildInstructions: [{ generation: 1 }],
               ledger: [],
            })
         ).ledger,
      ).toEqual([]);
   });

   it("NEVER reads a force as a re-seed, whoever asked", async () => {
      // Including an ON_DEMAND API caller, which is the case that used to
      // re-seed. A force says "do not reuse an unchanged table"; for an
      // incremental source, which is never reused, that is not a request at all.
      for (const trigger of ["on_demand", "scheduler"] as const) {
         expect(
            await contextArgsFor({ forceRefresh: true, trigger }),
         ).toMatchObject({ reseed: false });
      }
      // And the same for an orchestrated run, where no carry-forward even runs.
      expect(
         await contextArgsFor({
            forceRefresh: true,
            buildInstructions: [{ generation: 1 }],
         }),
      ).toMatchObject({ reseed: false });
   });

   it("reads `reseed` as the re-seed, whatever the force says", async () => {
      expect(await contextArgsFor({ reseed: true })).toMatchObject({
         reseed: true,
      });
      // Not conditioned on the trigger: a scheduled run that explicitly asks to
      // rebuild gets a rebuild.
      expect(
         await contextArgsFor({ reseed: true, trigger: "scheduler" }),
      ).toMatchObject({ reseed: true });
      expect(
         await contextArgsFor({ reseed: false, forceRefresh: true }),
      ).toMatchObject({ reseed: false });
   });

   // What the package binds now reaches the incremental context: the late
   // rows, each bound entry's build and, for a standalone run, the parent
   // builds each was reached over.
   async function contextFor(ledger?: unknown[]): Promise<{
      priorLateRows?: unknown;
      priorMergeKeysNotUnique?: unknown;
      boundEntries?: unknown;
      boundParentReads?: unknown;
   }> {
      const context: Record<string, unknown> = {};
      const svc = stubEngine({
         incrementalRunContext: sinon.stub().returns(context),
      });
      await svc
         .runBuild(
            "mat-1",
            "my-env",
            "pkg",
            {
               sourceNames: undefined,
               forceRefresh: false,
               buildInstructions: undefined,
               trigger: "on_demand",
               ...(ledger ? { ledger } : {}),
            } as unknown as Parameters<typeof svc.runBuild>[3],
            new AbortController().signal,
         )
         // Past the context, the bare one this spec hands the run may fail it.
         .catch(() => undefined);
      return context;
   }

   it("hands the run the bound tables' late rows, repeated merge keys, entries and parent reads", async () => {
      const lateRows = new Map([["build-orders", { rows: 1 }]]);
      const notUnique = new Map([["build-orders", { mergeKeys: ["id"] }]]);
      const entries = new Map([
         [
            "build-orders",
            { builtAt: "2026-11-01", ledger: { advancedBy: "run-1" } },
         ],
      ]);
      const parentReads = new Map([
         ["build-orders", [{ sourceEntityId: "build-parent", builtAt: "p1" }]],
      ]);
      setPackage(ctx.environmentStore, {
         boundTables: () => ({
            boundLateRows: () => lateRows,
            boundMergeKeysNotUnique: () => notUnique,
            boundIncrementalEntries: () => entries,
            boundParentReads: () => parentReads,
         }),
      });
      const standalone = await contextFor();
      expect(standalone.priorLateRows).toBe(lateRows);
      // Each with the build it is of, from the same bound snapshot.
      expect(standalone.priorMergeKeysNotUnique).toEqual(
         new Map([
            [
               "build-orders",
               { finding: { mergeKeys: ["id"] }, advancedBy: "run-1" },
            ],
         ]),
      );
      // The run merges each with what its own store holds (none here), so
      // they arrive as copies.
      expect(standalone.boundEntries).toEqual(entries);
      expect(standalone.boundParentReads).toEqual(parentReads);
      // A caller's ledger says which parent builds were read: the bound
      // parent reads are not handed over.
      const led = await contextFor([]);
      expect(led.boundEntries).toEqual(entries);
      expect(led.boundParentReads).not.toEqual(parentReads);
   });
});

describe("runInBackground (terminal recording)", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   const flush = () => new Promise((r) => setTimeout(r, 20));

   function background(): {
      runInBackground: (
         id: string,
         run: (signal: AbortSignal) => Promise<void>,
      ) => void;
      runningAbortControllers: Map<string, AbortController>;
   } {
      return ctx.service as unknown as {
         runInBackground: (
            id: string,
            run: (signal: AbortSignal) => Promise<void>,
         ) => void;
         runningAbortControllers: Map<string, AbortController>;
      };
   }

   it("counts a run in flight from hand-off until it settles, whatever it builds", async () => {
      // An extract-only run never reports a table build: the count must not
      // depend on one, or the memory governor reads the process as idle.
      let finish!: () => void;
      background().runInBackground(
         "bg-held",
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      expect(ctx.service.runsInFlight).toBe(1);
      await flush();
      expect(ctx.service.runsInFlight).toBe(1);
      finish();
      await flush();
      expect(ctx.service.runsInFlight).toBe(0);
   });

   it("counts a create in flight from its registration, before its run is handed off", () => {
      const lifecycle = (
         ctx.service as unknown as {
            lifecycle: {
               beginCreate: (owner: {
                  environmentName: string;
                  packageName: string;
               }) => { done: () => void };
            };
         }
      ).lifecycle;
      const create = lifecycle.beginCreate({
         environmentName: "env",
         packageName: "pkg",
      });
      expect(ctx.service.runsInFlight).toBe(1);
      create.done();
      expect(ctx.service.runsInFlight).toBe(0);
   });

   it("records FAILED with the error message when the run rejects", async () => {
      background().runInBackground("bg-1", async () => {
         throw new Error("boom");
      });
      await flush();

      expect(ctx.repository.updateMaterialization.calledOnce).toBe(true);
      expect(ctx.repository.updateMaterialization.firstCall.args[0]).toBe(
         "bg-1",
      );
      expect(
         ctx.repository.updateMaterialization.firstCall.args[1],
      ).toMatchObject({ status: "FAILED", error: "boom" });
   });

   describe("a shutdown", () => {
      /** A run that unwinds as its build does: at its abort, with the loop's own error. */
      const unwindsOnAbort = (signal: AbortSignal) =>
         new Promise<void>((_resolve, reject) => {
            const unwind = () =>
               setTimeout(() => reject(new BuildCancelledError()), 5);
            if (signal.aborted) unwind();
            else signal.addEventListener("abort", unwind);
         });

      it("aborts a run in flight, waits for it to unwind, and records it FAILED as interrupted", async () => {
         let signal: AbortSignal | undefined;
         background().runInBackground("bg-shutdown", (s) => {
            signal = s;
            return unwindsOnAbort(s);
         });

         await ctx.service.stopRunsForShutdown({ drainMs: 0, cancelMs: 5_000 });

         expect(signal?.aborted).toBe(true);
         expect(ctx.service.runsInFlight).toBe(0);
         expect(
            ctx.repository.updateMaterialization.firstCall.args[1],
         ).toMatchObject({
            status: "FAILED",
            error: "Interrupted: the server shut down",
            // Interrupted, not cancelled: a host may build it again.
            metadata: { errorCode: "RUN_INTERRUPTED", errorRetryable: true },
         });
      });

      it("lets a run finish within the drain before interrupting anything", async () => {
         let signal: AbortSignal | undefined;
         background().runInBackground(
            "bg-drained",
            (s) =>
               new Promise<void>((resolve) => {
                  signal = s;
                  setTimeout(resolve, 20);
               }),
         );

         await ctx.service.stopRunsForShutdown({
            drainMs: 5_000,
            cancelMs: 5_000,
         });

         expect(signal?.aborted).toBe(false);
         expect(ctx.repository.updateMaterialization.called).toBe(false);
      });

      it("interrupts a run the drain did not see finish", async () => {
         let signal: AbortSignal | undefined;
         background().runInBackground("bg-slow", (s) => {
            signal = s;
            return unwindsOnAbort(s);
         });

         await ctx.service.stopRunsForShutdown({
            drainMs: 20,
            cancelMs: 5_000,
         });

         expect(signal?.aborted).toBe(true);
         expect(
            ctx.repository.updateMaterialization.firstCall.args[1],
         ).toMatchObject({ status: "FAILED" });
      });

      it("stops waiting for a run that ignores its abort once the cancel wait ends, and records nothing for it", async () => {
         let finish!: () => void;
         background().runInBackground(
            "bg-stuck",
            () => new Promise<void>((resolve) => (finish = resolve)),
         );

         const started = Date.now();
         await ctx.service.stopRunsForShutdown({ drainMs: 0, cancelMs: 50 });

         expect(Date.now() - started).toBeGreaterThanOrEqual(45);
         expect(ctx.service.runsInFlight).toBe(1);
         // Its record stays active for the next boot's sweep.
         expect(ctx.repository.updateMaterialization.called).toBe(false);
         finish();
         await flush();
      });

      it("keeps a run stopped before the shutdown CANCELLED, not interrupted", async () => {
         const bg = background();
         bg.runInBackground("bg-stopped", (s) => unwindsOnAbort(s));
         // The stop lands first; the shutdown comes while it unwinds.
         bg.runningAbortControllers.get("bg-stopped")!.abort();
         await ctx.service.stopRunsForShutdown({ drainMs: 0, cancelMs: 5_000 });

         const recorded = ctx.repository.updateMaterialization.firstCall
            .args[1] as { status: string; metadata?: unknown };
         expect(recorded).toMatchObject({
            status: "CANCELLED",
            error: "Cancelled",
         });
         expect(recorded.metadata).toBeUndefined();
      });

      it("interrupts a run handed off after the shutdown began", async () => {
         await ctx.service.stopRunsForShutdown({ drainMs: 0, cancelMs: 0 });
         let signal: AbortSignal | undefined;
         background().runInBackground("bg-late", (s) => {
            signal = s;
            return unwindsOnAbort(s);
         });
         await flush();

         expect(signal?.aborted).toBe(true);
         expect(
            ctx.repository.updateMaterialization.firstCall.args[1],
         ).toMatchObject({
            status: "FAILED",
            error: "Interrupted: the server shut down",
         });
      });
   });

   it("records CANCELLED when the run aborts cooperatively", async () => {
      const bg = background();
      bg.runInBackground("bg-2", async () => {
         bg.runningAbortControllers.get("bg-2")!.abort();
         throw new Error("boom");
      });
      await flush();

      expect(
         ctx.repository.updateMaterialization.firstCall.args[1],
      ).toMatchObject({ status: "CANCELLED", error: "Cancelled" });
   });

   it("keeps the real error's message in the metadata when a cancel races a failure", async () => {
      ctx.repository.getMaterializationById.resolves(
         makeMaterialization({ metadata: { trigger: "on_demand" } }),
      );
      const bg = background();
      bg.runInBackground("bg-race", async () => {
         bg.runningAbortControllers.get("bg-race")!.abort();
         throw new Error("deadlock detected");
      });
      await flush();

      expect(
         ctx.repository.updateMaterialization.firstCall.args[1],
      ).toMatchObject({
         status: "CANCELLED",
         error: "Cancelled",
         metadata: { trigger: "on_demand", errorAtCancel: "deadlock detected" },
      });
   });

   it("adds nothing to the metadata for the loop's own cancellation", async () => {
      const bg = background();
      bg.runInBackground("bg-own", async () => {
         bg.runningAbortControllers.get("bg-own")!.abort();
         throw new BuildCancelledError();
      });
      await flush();

      const recorded = ctx.repository.updateMaterialization.firstCall
         .args[1] as { metadata?: unknown };
      expect(recorded).toMatchObject({ status: "CANCELLED" });
      expect(recorded.metadata).toBeUndefined();
   });

   it("clears the abort controller once the run settles", async () => {
      const bg = background();
      bg.runInBackground("bg-3", async () => {});
      await flush();
      expect(bg.runningAbortControllers.has("bg-3")).toBe(false);
   });

   it("logs the failure with its stack when the run rejects", async () => {
      const errorStub = sinon.stub(logger, "error");
      try {
         background().runInBackground("bg-4", async () => {
            throw Object.assign(new Error("boom"), { code: "XX000" });
         });
         await flush();

         expect(errorStub.calledOnce).toBe(true);
         const [message, meta] = errorStub.firstCall.args as unknown as [
            string,
            { runId: string; code: string; stack?: string },
         ];
         expect(message).toBe("Materialization run failed");
         expect(meta.runId).toBe("bg-4");
         expect(meta.code).toBe("XX000");
         // The stack's frames locate the throw; its message line, which can
         // quote SQL, is left off (it is on the run's record).
         expect(meta.stack).toContain("at ");
         expect(meta.stack).not.toContain("boom");
      } finally {
         errorStub.restore();
      }
   });

   it("logs a cancellation as info, not as a failure", async () => {
      const errorStub = sinon.stub(logger, "error");
      const infoStub = sinon.stub(logger, "info");
      try {
         const bg = background();
         bg.runInBackground("bg-5", async () => {
            bg.runningAbortControllers.get("bg-5")!.abort();
            throw new Error("boom");
         });
         await flush();

         expect(errorStub.called).toBe(false);
         expect(infoStub.calledOnce).toBe(true);
         const [message, meta] = infoStub.firstCall.args as unknown as [
            string,
            { materializationId: string; code: string },
         ];
         expect(message).toBe("Materialization run cancelled");
         // An abort that races a genuine failure records "Cancelled", so this is
         // the only place the real error's code is reported.
         expect(meta.code).toBe("Error");
         expect(JSON.stringify(meta)).not.toContain("boom");
      } finally {
         errorStub.restore();
         infoStub.restore();
      }
   });

   describe("a run whose record is already terminal when it throws", () => {
      /** The logger's error, warn and info, stubbed for one test. */
      function stubLogs() {
         const stubs = {
            error: sinon.stub(logger, "error"),
            warn: sinon.stub(logger, "warn"),
            info: sinon.stub(logger, "info"),
         };
         return {
            ...stubs,
            restore: () => Object.values(stubs).forEach((s) => s.restore()),
         };
      }

      const terminal: MaterializationStatus[] = [
         "MANIFEST_FILE_READY",
         "CANCELLED",
         "FAILED",
      ];
      for (const status of terminal) {
         it(`keeps ${status} when the run throws after it was recorded`, async () => {
            ctx.repository.getMaterializationById.resolves(
               makeMaterialization({ status: "PENDING" }),
            );
            const logs = stubLogs();
            try {
               background().runInBackground("bg-late", async () => {
                  // The terminal write lands (this process's commit, or
                  // another process's stop) before the run's own late throw.
                  ctx.repository.getMaterializationById.resolves(
                     makeMaterialization({ status }),
                  );
                  throw new Error("late failure");
               });
               await flush();
            } finally {
               logs.restore();
            }

            expect(ctx.repository.updateMaterialization.called).toBe(false);
            // Reported as a late throw the record kept, never as the run's
            // failure.
            expect(logs.error.called).toBe(false);
            expect((logs.warn.firstCall.args as unknown as [string])[0]).toBe(
               "Materialization run threw after its status was recorded; keeping it",
            );
         });
      }

      it("keeps a CANCELLED another process recorded when this one is aborted too", async () => {
         ctx.repository.getMaterializationById.resolves(
            makeMaterialization({ status: "CANCELLED", error: "Cancelled" }),
         );
         const bg = background();
         const logs = stubLogs();
         try {
            bg.runInBackground("bg-both", async () => {
               bg.runningAbortControllers.get("bg-both")!.abort();
               throw new Error("deadlock detected");
            });
            await flush();
         } finally {
            logs.restore();
         }

         expect(ctx.repository.updateMaterialization.called).toBe(false);
         expect(logs.error.called).toBe(false);
      });

      it("still records FAILED when the record cannot be read", async () => {
         ctx.repository.getMaterializationById.rejects(new Error("db down"));
         const warnStub = sinon.stub(logger, "warn");
         try {
            background().runInBackground("bg-unread", async () => {
               throw new Error("boom");
            });
            await flush();
         } finally {
            warnStub.restore();
         }

         expect(
            ctx.repository.updateMaterialization.firstCall.args[1],
         ).toMatchObject({ status: "FAILED", error: "boom" });
      });
   });

   it("keeps a DSN out of the run-level log and redacts it from the record", async () => {
      // A whole-run throw has no connection to redact against, but a connect
      // failure while resolving the package's connections echoes the DSN.
      const errorStub = sinon.stub(logger, "error");
      try {
         background().runInBackground("bg-6", async () => {
            throw new Error(
               "connect failed: postgres://admin:hunter2@db.internal:5432/analytics",
            );
         });
         await flush();

         // The log carries no message at all, only the code.
         expect(JSON.stringify(errorStub.firstCall.args)).not.toContain(
            "hunter2",
         );

         const recorded = ctx.repository.updateMaterialization.firstCall
            .args[1] as { error?: string };
         expect(
            recorded.error,
            "the persisted record must not carry it either",
         ).not.toContain("hunter2");
      } finally {
         errorStub.restore();
      }
   });
});

describe("P6-21: a run's record names no storage path", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   it("redacts a storage URL from a whole-run failure's recorded error", async () => {
      const errorStub = sinon.stub(logger, "error");
      try {
         const service = ctx.service as unknown as {
            runInBackground: (id: string, run: () => Promise<void>) => void;
         };
         service.runInBackground("bg-storage", async () => {
            throw new Error(
               "HTTP GET error on 'https://storage.googleapis.com/bkt/org_1/db_2/t.parquet' (HTTP 500)",
            );
         });
         for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
         const recorded = ctx.repository.updateMaterialization.firstCall
            .args[1] as { error?: string };
         expect(recorded.error).toContain("<storage path>");
         expect(recorded.error).not.toMatch(/googleapis|bkt|org_1/);
      } finally {
         errorStub.restore();
      }
   });
});

describe("transition (state machine)", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   function transition(): (
      id: string,
      next: MaterializationStatus,
   ) => Promise<unknown> {
      const { lifecycle } = ctx.service as unknown as {
         lifecycle: {
            transition: (
               id: string,
               next: MaterializationStatus,
            ) => Promise<unknown>;
         };
      };
      return lifecycle.transition.bind(lifecycle);
   }

   it("throws MaterializationNotFoundError when the record is gone", async () => {
      ctx.repository.getMaterializationById.resolves(null);
      await expect(
         transition()("mat-1", "MANIFEST_ROWS_READY"),
      ).rejects.toThrow(MaterializationNotFoundError);
   });

   it("rejects a transition the state machine disallows", async () => {
      ctx.repository.getMaterializationById.resolves(
         makeMaterialization({ status: "MANIFEST_FILE_READY" }),
      );
      // MANIFEST_FILE_READY is terminal; nothing follows it.
      await expect(transition()("mat-1", "PENDING")).rejects.toThrow(
         InvalidStateTransitionError,
      );
      expect(ctx.repository.updateMaterialization.called).toBe(false);
   });

   it("persists a valid transition", async () => {
      ctx.repository.getMaterializationById.resolves(
         makeMaterialization({ status: "PENDING" }),
      );
      ctx.repository.updateMaterialization.resolves(
         makeMaterialization({ status: "MANIFEST_ROWS_READY" }),
      );
      await transition()("mat-1", "MANIFEST_ROWS_READY");
      expect(
         ctx.repository.updateMaterialization.calledOnceWith("mat-1", {
            status: "MANIFEST_ROWS_READY",
         }),
      ).toBe(true);
   });
});
