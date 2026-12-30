// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { runColumnsOf } from "../../../test_helpers/materialization_test_fixtures";
import {
   INTERRUPTED_RUN_ERROR,
   INTERRUPTED_RUN_METADATA,
   LEASE_EXPIRED_RUN_ERROR,
   SHUTDOWN_INTERRUPTED_RUN_ERROR,
   type Materialization,
   type MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import {
   generationPastResumed,
   keptByResume,
   resumeDecision,
   RunResumer,
   type ResumeCreateOptions,
   type ResumedTargets,
} from "./run_resume";
import { buildStampField, OWNED_TABLE_MARK } from "./table_mark_sql";

const at = (s: number) => new Date(Date.UTC(2026, 11, 18, 0, 0, s));

function run(
   id: string,
   createdS: number,
   overrides: Partial<Materialization> = {},
): Materialization {
   const metadata = overrides.metadata ?? {
      mode: "auto",
      trigger: "on_demand",
      ...INTERRUPTED_RUN_METADATA,
   };
   return {
      ...runColumnsOf(metadata),
      id,
      environmentId: "env-1",
      packageName: "pkg",
      status: "FAILED",
      manifest: null,
      startedAt: at(createdS),
      completedAt: at(createdS + 1),
      error: INTERRUPTED_RUN_ERROR,
      metadata,
      version: null,
      createdAt: at(createdS),
      updatedAt: at(createdS + 1),
      revision: 1,
      ...overrides,
   };
}

const target = (
   phase: MaterializationTarget["phase"],
   overrides: Partial<MaterializationTarget> = {},
): MaterializationTarget => ({
   materializationId: "r1",
   sourceEntityId: "addr-1",
   environmentId: "env-1",
   kind: "stored",
   address: "addr-1",
   generation: 3,
   physicalTableName: "t",
   stagingTableName: null,
   phase,
   statementHandles: null,
   entry:
      phase === "swapped" ? { sourceEntityId: "addr-1", generation: 3 } : null,
   deltaRange: null,
   owes: null,
   updatedAt: at(0),
   startedAt: null,
   ...overrides,
});

describe("resumeDecision", () => {
   it("resumes a standalone run interrupted by a crash, a shutdown or a lapsed lease", () => {
      for (const error of [
         INTERRUPTED_RUN_ERROR,
         SHUTDOWN_INTERRUPTED_RUN_ERROR,
         LEASE_EXPIRED_RUN_ERROR,
      ]) {
         const r = run("r1", 0, { error });
         expect(resumeDecision(r, [r], [target("swapped")])).toEqual({
            kind: "resume",
         });
      }
   });

   it("never resumes a host-instructed run", () => {
      const r = run("r1", 0, {
         metadata: { mode: "orchestrated", ...INTERRUPTED_RUN_METADATA },
      });
      expect(resumeDecision(r, [r], [target("swapped")])).toEqual({
         kind: "skip",
         reason: "host_instructed",
      });
   });

   it("never resumes a resume", () => {
      const r = run("r2", 0, {
         metadata: {
            mode: "auto",
            resumeOf: "r1",
            ...INTERRUPTED_RUN_METADATA,
         },
      });
      expect(resumeDecision(r, [r], [target("swapped")])).toEqual({
         kind: "skip",
         reason: "repeated",
      });
   });

   it("skips a run a later run of its package and version superseded, but not one of another version", () => {
      const r = run("r1", 0, { version: "1.0.0" });
      expect(
         resumeDecision(
            r,
            [
               run("r2", 5, {
                  status: "MANIFEST_FILE_READY",
                  version: "1.0.0",
               }),
               r,
            ],
            [target("swapped")],
         ),
      ).toEqual({ kind: "skip", reason: "superseded" });
      expect(
         resumeDecision(
            r,
            [
               run("r2", 5, {
                  status: "MANIFEST_FILE_READY",
                  version: "2.0.0",
               }),
               r,
            ],
            [target("swapped")],
         ),
      ).toEqual({ kind: "resume" });
   });

   it("skips a run that recorded no table it builds", () => {
      const r = run("r1", 0);
      expect(resumeDecision(r, [r], [])).toEqual({
         kind: "skip",
         reason: "nothing_recorded",
      });
   });

   it("waits while a target's repair is owed", () => {
      const r = run("r1", 0);
      for (const phase of ["building", "built", "swapping"] as const) {
         expect(
            resumeDecision(r, [r], [target("swapped"), target(phase)]),
         ).toEqual({ kind: "wait" });
      }
   });

   it("decides nothing for a run not interrupted, or one already decided", () => {
      const failed = run("r1", 0, { error: "boom" });
      expect(resumeDecision(failed, [failed], [target("swapped")])).toBe(
         undefined,
      );
      const resumed = run("r1", 0, {
         metadata: { resumedBy: "r2", ...INTERRUPTED_RUN_METADATA },
      });
      expect(resumeDecision(resumed, [resumed], [target("swapped")])).toBe(
         undefined,
      );
      const skipped = run("r1", 0, {
         metadata: { resumeSkipped: "refused", ...INTERRUPTED_RUN_METADATA },
      });
      expect(resumeDecision(skipped, [skipped], [target("swapped")])).toBe(
         undefined,
      );
   });
});

/** A resumer over an in-memory store holding `runs`. */
function resumerOver(
   runs: Materialization[],
   targets: Record<string, MaterializationTarget[]>,
   opts: {
      create?: (o: ResumeCreateOptions) => Promise<Materialization>;
      stopping?: () => boolean;
      /** Called as the pass reads a run's targets. */
      onTargets?: () => void;
   } = {},
) {
   const byId = new Map(runs.map((r) => [r.id, r]));
   // The package's locks, as one queue: what a reclaim of swept runs holds
   // while it rewrites their metadata.
   let tail: Promise<unknown> = Promise.resolve();
   const underPackageLocks = <T>(fn: () => Promise<T>): Promise<T> => {
      const next = tail.then(fn);
      tail = next.catch(() => undefined);
      return next;
   };
   const created: ResumeCreateOptions[] = [];
   const store = {
      listMaterializations: async () =>
         [...byId.values()].sort(
            (a, b) => b.createdAt.getTime() - a.createdAt.getTime(),
         ),
      listMaterializationTargets: async (id: string) => {
         opts.onTargets?.();
         return targets[id] ?? [];
      },
      getMaterializationById: async (id: string) => byId.get(id) ?? null,
      updateMaterialization: async (
         id: string,
         update: { metadata?: Record<string, unknown> | null },
      ) => {
         const r = { ...byId.get(id)!, metadata: update.metadata ?? null };
         byId.set(id, r);
         return r;
      },
   };
   const resumer = new RunResumer({
      store: () => store as never,
      environmentIdOf: async () => "env-1",
      create: async (_env, _pkg, o) => {
         created.push(o);
         if (opts.create) return opts.create(o);
         const r = run(`resume-of-${o.resumeOf}`, 100, {
            status: "PENDING",
            error: null,
            metadata: { mode: "auto", resumeOf: o.resumeOf },
         });
         byId.set(r.id, r);
         return r;
      },
      stopping: opts.stopping ?? (() => false),
      underPackageLocks: (_env, _pkg, fn) => underPackageLocks(fn),
   });
   resumer.configure({ enabled: true });
   return { resumer, created, byId, store, underPackageLocks };
}

describe("RunResumer", () => {
   it("resumes with the interrupted run's own options and links the two", async () => {
      const r = run("r1", 0, {
         version: "1.2.0",
         metadata: {
            mode: "auto",
            trigger: "on_demand",
            forceRefresh: true,
            reseed: false,
            sourceNames: ["a"],
            ...INTERRUPTED_RUN_METADATA,
         },
      });
      const { resumer, created, byId } = resumerOver([r], {
         r1: [target("swapped")],
      });
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(1);
      expect(created[0]).toMatchObject({
         sourceNames: ["a"],
         forceRefresh: true,
         reseed: false,
         trigger: "on_demand",
         resumeOf: "r1",
      });
      expect(String(created[0].versionId)).toBe("1.2.0");
      expect(byId.get("r1")!.metadata?.resumedBy).toBe("resume-of-r1");
      // At most one attempt: the next load resumes nothing more.
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(1);
   });

   it("marks the run under the package's locks: a reclaim rewriting its metadata meanwhile loses neither write", async () => {
      const r = run("r1", 0);
      const { resumer, byId, store, underPackageLocks } = resumerOver([r], {
         r1: [target("swapped")],
      });
      // A reclaim of swept runs reads the run's metadata under the locks,
      // and writes it back once its drops settle.
      let release = () => {};
      const dropsSettled = new Promise<void>((done) => (release = done));
      let read = () => {};
      const reclaimRead = new Promise<void>((done) => (read = done));
      const reclaim = underPackageLocks(async () => {
         const current = await store.getMaterializationById("r1");
         read();
         await dropsSettled;
         await store.updateMaterialization("r1", {
            metadata: { ...(current!.metadata ?? {}), sweptReclaimed: true },
         });
      });
      await reclaimRead;
      const pass = resumer.resumePackage("e", "pkg");
      // Let the pass run as far as it can before the reclaim writes. The
      // count is load-bearing: the pass must reach the mark's read inside it,
      // or the test passes without the race (it fails without the fix today).
      for (let i = 0; i < 20; i++) await Promise.resolve();
      release();
      await Promise.all([reclaim, pass]);
      expect(byId.get("r1")!.metadata).toMatchObject({
         resumedBy: "resume-of-r1",
         sweptReclaimed: true,
      });
   });

   it("records a repeated interruption RUN_INTERRUPTED_REPEATEDLY, not retryable", async () => {
      const r = run("r2", 0, {
         metadata: {
            mode: "auto",
            resumeOf: "r1",
            ...INTERRUPTED_RUN_METADATA,
         },
      });
      const { resumer, created, byId } = resumerOver([r], {
         r2: [target("swapped")],
      });
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(0);
      expect(byId.get("r2")!.metadata).toMatchObject({
         errorCode: "RUN_INTERRUPTED_REPEATEDLY",
         errorRetryable: false,
         resumeSkipped: "repeated",
      });
   });

   it("records a refused create, and does not try it again", async () => {
      const r = run("r1", 0);
      const { resumer, created, byId } = resumerOver(
         [r],
         { r1: [target("swapped")] },
         {
            create: async () => {
               throw new Error("version gone");
            },
         },
      );
      await resumer.resumePackage("e", "pkg");
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(1);
      expect(byId.get("r1")!.metadata?.resumeSkipped).toBe("refused");
   });

   it("leaves a run whose repair is owed for the next load, unmarked", async () => {
      const r = run("r1", 0);
      const { resumer, created, byId } = resumerOver([r], {
         r1: [target("building")],
      });
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(0);
      expect(byId.get("r1")!.metadata?.resumeSkipped).toBeUndefined();
   });

   it("resumes nothing once a shutdown has begun, or when off", async () => {
      const r = run("r1", 0);
      const stopping = resumerOver(
         [r],
         { r1: [target("swapped")] },
         { stopping: () => true },
      );
      await stopping.resumer.resumePackage("e", "pkg");
      expect(stopping.created).toHaveLength(0);
      const off = resumerOver([run("r1", 0)], { r1: [target("swapped")] });
      off.resumer.configure({ enabled: false });
      await off.resumer.resumePackage("e", "pkg");
      expect(off.created).toHaveLength(0);
   });

   it("one load at a time: two loads at once resume a run once", async () => {
      const r = run("r1", 0);
      const { resumer, created } = resumerOver([r], {
         r1: [target("swapped")],
      });
      await Promise.all([
         resumer.resumePackage("e", "pkg"),
         resumer.resumePackage("e", "pkg"),
      ]);
      expect(created).toHaveLength(1);
   });

   it("resumes a scheduled run as a scheduled run", async () => {
      const r = run("r1", 0, {
         metadata: {
            mode: "auto",
            trigger: "scheduler",
            ...INTERRUPTED_RUN_METADATA,
         },
      });
      const { resumer, created } = resumerOver([r], {
         r1: [target("swapped")],
      });
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(1);
      expect(created[0].trigger).toBe("scheduler");
   });

   it("creates no resume when the shutdown begins while the pass reads a run's targets", async () => {
      const r = run("r1", 0);
      let stop = () => {};
      const { resumer, created, byId } = resumerOver(
         [r],
         { r1: [target("swapped")] },
         { onTargets: () => stop() },
      );
      stop = () => resumer.stop();
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(0);
      expect(byId.get("r1")!.metadata?.resumeSkipped).toBeUndefined();
      expect(byId.get("r1")!.metadata?.resumedBy).toBeUndefined();
   });

   it("a create the shutdown stops is no refusal: the next boot decides", async () => {
      const r = run("r1", 0);
      let stop = () => {};
      const { resumer, byId } = resumerOver(
         [r],
         { r1: [target("swapped")] },
         {
            create: async () => {
               stop();
               throw new Error("interrupted by the shutdown");
            },
         },
      );
      stop = () => resumer.stop();
      await resumer.resumePackage("e", "pkg");
      expect(byId.get("r1")!.metadata?.resumeSkipped).toBeUndefined();
   });

   it("resumes nothing once a shutdown has begun, even a pass already under way", async () => {
      const r = run("r1", 0);
      const { resumer, created, byId } = resumerOver([r], {
         r1: [target("swapped")],
      });
      const pass = resumer.resumePackage("e", "pkg");
      // The shutdown begins before the pass reads its runs.
      resumer.stop();
      await pass;
      await resumer.resumePackage("e", "pkg");
      expect(created).toHaveLength(0);
      // Not recorded either way: the next boot decides.
      expect(byId.get("r1")!.metadata?.resumeSkipped).toBeUndefined();
      expect(byId.get("r1")!.metadata?.resumedBy).toBeUndefined();
   });
});

describe("keptByResume", () => {
   const resumed: ResumedTargets = [
      target("swapped", {
         entry: { sourceEntityId: "addr-1", generation: 3, rowCount: 7 },
      }),
   ];
   /** A DuckDB-dialect connection whose table `t` carries `comment`. */
   const connection = (comment: string | undefined) => ({
      dialectName: "duckdb",
      runSQL: async () => ({
         rows: comment === undefined ? [] : [{ kind: "BASE TABLE", comment }],
      }),
   });
   const stampOf = (generation: number, run?: string) =>
      `${OWNED_TABLE_MARK} owner=e%2Fpkg ${buildStampField({
         address: "addr-1",
         generation,
         reseed: false,
         ...(run ? { run } : {}),
      })}`;

   it("keeps the recorded entry while the table's stamp names its build", async () => {
      const kept = await keptByResume({
         resumed,
         instruction: { physicalTableName: "t", generation: 3 },
         address: "addr-1",
         connection: connection(stampOf(3)) as never,
         upstreamBuilt: false,
      });
      expect(kept).toMatchObject({ rowCount: 7, reused: "resumed" });
   });

   it("builds a table rebuilt or dropped since, another generation, or none recorded", async () => {
      const cases = [
         { comment: stampOf(4), generation: 3 },
         { comment: undefined, generation: 3 },
         { comment: stampOf(3, "other-run"), generation: 3 },
         { comment: stampOf(3), generation: 4 },
      ];
      for (const c of cases) {
         expect(
            await keptByResume({
               resumed,
               instruction: {
                  physicalTableName: "t",
                  generation: c.generation,
               },
               address: "addr-1",
               connection: connection(c.comment) as never,
               upstreamBuilt: false,
            }),
         ).toBeUndefined();
      }
      expect(
         await keptByResume({
            resumed: undefined,
            instruction: { physicalTableName: "t", generation: 3 },
            address: "addr-1",
            connection: connection(stampOf(3)) as never,
            upstreamBuilt: false,
         }),
      ).toBeUndefined();
      // Its stamp still names its build, but a table it reads was built
      // again in this run: built again over it.
      expect(
         await keptByResume({
            resumed,
            instruction: { physicalTableName: "t", generation: 3 },
            address: "addr-1",
            connection: connection(stampOf(3)) as never,
            upstreamBuilt: true,
         }),
      ).toBeUndefined();
   });

   it("builds a table that a host's build, or a later one, replaced at its generation", async () => {
      const builtAt = "2026-12-18T00:00:10.900Z";
      const second = Date.parse("2026-12-18T00:00:10Z") / 1000;
      const keeps = async (stamp: { at?: number; host?: true }) =>
         (await keptByResume({
            resumed: [
               target("swapped", {
                  entry: { sourceEntityId: "addr-1", generation: 3, builtAt },
               }),
            ],
            instruction: { physicalTableName: "t", generation: 3 },
            address: "addr-1",
            connection: connection(
               `${OWNED_TABLE_MARK} owner=e%2Fpkg ${buildStampField({
                  address: "addr-1",
                  generation: 3,
                  reseed: false,
                  ...stamp,
               })}`,
            ) as never,
            upstreamBuilt: false,
         })) !== undefined;
      // Its own: stamped in the second it was built in, or before, or by a
      // release that stamped no time.
      expect(await keeps({ at: second })).toBe(true);
      expect(await keeps({ at: second - 60 })).toBe(true);
      expect(await keeps({})).toBe(true);
      expect(await keeps({ at: second + 1 })).toBe(false);
      expect(await keeps({ at: second - 60, host: true })).toBe(false);
   });

   it("builds a table it does not keep one past the generation it was recorded at", () => {
      expect(
         generationPastResumed(
            resumed,
            { physicalTableName: "t", generation: 3 },
            "addr-1",
         ),
      ).toBe(4);
      // Any other build builds at the generation it was given.
      expect(
         generationPastResumed(
            resumed,
            { physicalTableName: "t", generation: 5 },
            "addr-1",
         ),
      ).toBeUndefined();
      expect(
         generationPastResumed(
            resumed,
            { physicalTableName: "other", generation: 3 },
            "addr-1",
         ),
      ).toBeUndefined();
   });
});
