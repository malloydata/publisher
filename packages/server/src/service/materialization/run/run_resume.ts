// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A standalone run a crash or a shutdown interrupted, resumed once its
 * package next loads (docs/local-state.md, "A run resumed on boot"). The
 * resume is a new run, linked both ways: `metadata.resumeOf` on it, and
 * `metadata.resumedBy` on the run it resumes. A new run, not the same one
 * revived: the interrupted run's record is settled (FAILED is terminal, and
 * may have been read so), and everything a run names in the warehouse (its
 * run tag on each statement, its backup and scratch names) stays one run's,
 * so a statement of the first attempt a cancel could not confirm is never
 * taken for one of the resume's.
 *
 * What the resume does with each table the interrupted run recorded
 * (target_checkpoints.ts):
 *
 * - `swapped`: kept. Its entry is committed again, marked `reused:
 *   "resumed"`, while the table's build stamp still names that build and
 *   the resume builds the same generation of the same address into the same
 *   table ({@link keptByResume}); anything else is built again.
 * - left `building`, `built` or `swapping`: settled first by the standalone
 *   repair (target_repair.ts), then built again. A run whose repair is still
 *   owed waits: it is offered again at the next load or run.
 * - every other: built.
 *
 * Bounded: a run is resumed at most once. A resume that is interrupted in
 * turn is recorded {@link RUN_INTERRUPTED_REPEATEDLY_CODE}, not retryable,
 * and not resumed. One that fails ends FAILED as any run does. A run a host
 * instructed is never resumed: the host re-sends it, and the re-send is the
 * one actor that settles its tables. A run the scheduler fired is resumed
 * only when the scheduler's admission takes it ({@link ResumeAdmission}).
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import {
   isSweptRun,
   RUN_INTERRUPTED_REPEATEDLY_CODE,
   type Materialization,
   type MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import { VersionRef } from "../../identity";
import type { RunStore } from "../host";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { readRunHistory } from "./run_history";
import { stampNames } from "./table_mark_sql";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";
import { isOpenTarget } from "./target_repair";

/** On a resume: the run it resumes. */
export const RESUME_OF_KEY = "resumeOf";
/** On an interrupted run: the run that resumed it. */
export const RESUMED_BY_KEY = "resumedBy";
/** On an interrupted run: why it was not resumed ({@link ResumeSkip}). */
export const RESUME_SKIPPED_KEY = "resumeSkipped";
/** The `reused` an entry a resume kept from the run it resumes carries. */
export const RESUMED = "resumed";

/**
 * Why an interrupted run is not resumed:
 * - `host_instructed`: its host re-sends it;
 * - `repeated`: it is itself a resume;
 * - `superseded`: a later run of its package (and version) was created;
 * - `nothing_recorded`: it recorded no table it builds (it stopped before
 *   planning, or ran on a release before 0.28.0);
 * - `refused`: the resume's create was refused (its version is gone, or no
 *   longer latest).
 */
export type ResumeSkip =
   | "host_instructed"
   | "repeated"
   | "superseded"
   | "nothing_recorded"
   | "refused";

/** What becomes of one interrupted run at a load. */
export type ResumeDecision =
   | { kind: "resume" }
   | { kind: "skip"; reason: ResumeSkip }
   /** Its repair is still owed: offered again at the next load or run. */
   | { kind: "wait" };

/**
 * Whether `run` is decided already (resumed, or recorded why not), or was
 * not interrupted at all: nothing more is done with it.
 */
function settledForResume(run: Materialization): boolean {
   return (
      !isSweptRun(run) ||
      run.metadata?.[RESUMED_BY_KEY] !== undefined ||
      run.metadata?.[RESUME_SKIPPED_KEY] !== undefined
   );
}

/**
 * What becomes of interrupted run `run`, given its package's `history` and
 * its recorded `targets`; undefined when nothing does ({@link settledForResume}).
 */
export function resumeDecision(
   run: Materialization,
   history: readonly Materialization[],
   targets: readonly Pick<MaterializationTarget, "phase">[],
): ResumeDecision | undefined {
   if (settledForResume(run)) return undefined;
   if (run.metadata?.mode === "orchestrated") {
      return { kind: "skip", reason: "host_instructed" };
   }
   if (typeof run.metadata?.[RESUME_OF_KEY] === "string") {
      return { kind: "skip", reason: "repeated" };
   }
   if (
      history.some(
         (m) =>
            m.id !== run.id &&
            m.version === run.version &&
            m.createdAt.getTime() > run.createdAt.getTime(),
      )
   ) {
      return { kind: "skip", reason: "superseded" };
   }
   if (targets.length === 0) {
      return { kind: "skip", reason: "nothing_recorded" };
   }
   if (targets.some(isOpenTarget)) return { kind: "wait" };
   return { kind: "resume" };
}

/**
 * The scheduler's say over resuming a run it fired: a resume is one of its
 * runs in flight, so it counts against the scheduler's cap. Absent, every
 * resume is admitted.
 */
export interface ResumeAdmission {
   /** Whether `run`, which the scheduler fired, may resume now. */
   admit(run: Materialization): boolean;
   /** The resume of a scheduler-fired run, created: the scheduler's from now on. */
   resumed(
      resume: Materialization,
      owner: { environmentName: string; packageName: string },
   ): void;
}

/** What a resume's create is given: the interrupted run's own options. */
export interface ResumeCreateOptions {
   versionId?: VersionRef;
   sourceNames?: string[];
   forceRefresh: boolean;
   reseed: boolean;
   trigger: "on_demand" | "scheduler";
   resumeOf: string;
}

/** What the resumer reads and writes. */
export interface RunResumerDeps {
   store: () => Pick<
      RunStore,
      | "listMaterializationTargets"
      | "updateMaterialization"
      | "getMaterializationById"
      | "listMaterializations"
      | "listRunHistory"
   >;
   environmentIdOf(environmentName: string): Promise<string>;
   create(
      environmentName: string,
      packageName: string,
      options: ResumeCreateOptions,
   ): Promise<Materialization>;
   /** True once a shutdown has begun: nothing more is resumed. */
   stopping(): boolean;
}

/** How the resumer is set: off until main_server.ts reads the setting. */
export interface ResumeConfig {
   /** `materialization.resumeOnBoot`. */
   enabled: boolean;
   admission?: ResumeAdmission;
   /** How often a resume the admission held is offered again, in ms. */
   retryMs?: number;
}

/** The scheduler's runs, as their metadata names them. */
function firedByScheduler(run: Materialization): boolean {
   return run.metadata?.trigger === "scheduler";
}

/** Resumes each package's interrupted standalone runs, once. */
export class RunResumer {
   private config: ResumeConfig = { enabled: false };
   /** One pass per package at a time: two loads never resume one run twice. */
   private readonly passes = new Map<string, Promise<void>>();
   /** Packages with a resume the admission held, offered again on a timer. */
   private readonly held = new Map<
      string,
      { environmentName: string; packageName: string }
   >();
   private timer: ReturnType<typeof setInterval> | undefined;

   constructor(private readonly deps: RunResumerDeps) {}

   configure(config: ResumeConfig): void {
      this.config = config;
   }

   get enabled(): boolean {
      return this.config.enabled;
   }

   /** No resume is offered again. */
   stop(): void {
      if (this.timer) clearInterval(this.timer);
      this.timer = undefined;
      this.held.clear();
   }

   /**
    * Resume what `packageName`'s interrupted runs owe, recording why for
    * each it does not resume. Never throws.
    */
   resumePackage(environmentName: string, packageName: string): Promise<void> {
      if (!this.config.enabled || this.deps.stopping()) {
         return Promise.resolve();
      }
      const key = `${environmentName}\u0000${packageName}`;
      const previous = this.passes.get(key) ?? Promise.resolve();
      const pass = previous.then(() =>
         this.pass(environmentName, packageName).catch((err: unknown) => {
            logger.warn("Could not resume a package's interrupted runs", {
               environmentName,
               packageName,
               code: errorCodeOf(err),
            });
         }),
      );
      this.passes.set(key, pass);
      void pass.finally(() => {
         if (this.passes.get(key) === pass) this.passes.delete(key);
      });
      return pass;
   }

   private async pass(
      environmentName: string,
      packageName: string,
   ): Promise<void> {
      const environmentId = await this.deps.environmentIdOf(environmentName);
      const store = this.deps.store();
      const history = await readRunHistory(store, environmentId, packageName);
      for (const run of history) {
         if (settledForResume(run) || this.deps.stopping()) continue;
         const targets = await store.listMaterializationTargets(run.id);
         const decision = resumeDecision(run, history, targets);
         if (!decision || decision.kind === "wait") continue;
         if (decision.kind === "skip") {
            await this.skip(run, decision.reason);
            continue;
         }
         await this.resume(run, { environmentName, packageName });
      }
   }

   /** Record why `run` is not resumed; a repeated interruption is not retryable. */
   private async skip(run: Materialization, reason: ResumeSkip): Promise<void> {
      await this.mark(run, {
         [RESUME_SKIPPED_KEY]: reason,
         ...(reason === "repeated"
            ? {
                 errorCode: RUN_INTERRUPTED_REPEATEDLY_CODE,
                 errorRetryable: false,
              }
            : {}),
      });
      const fields = {
         runId: run.id,
         packageName: run.packageName,
         versionId: run.version,
         reason,
      };
      if (reason === "repeated") {
         logger.warn(
            "Not resuming an interrupted run: it was itself a resume, and a run resumes once",
            fields,
         );
      } else if (reason === "host_instructed") {
         logger.info(
            "Not resuming an interrupted host-instructed run: its host re-sends it",
            fields,
         );
      } else {
         logger.info("Not resuming an interrupted run", fields);
      }
   }

   private async resume(
      run: Materialization,
      owner: { environmentName: string; packageName: string },
   ): Promise<void> {
      const { admission } = this.config;
      if (firedByScheduler(run) && admission && !admission.admit(run)) {
         this.hold(owner);
         logger.info(
            "Holding the resume of an interrupted scheduled run: the scheduler is at its cap",
            { runId: run.id, packageName: owner.packageName },
         );
         return;
      }
      const metadata = run.metadata ?? {};
      let resumed: Materialization;
      try {
         resumed = await this.deps.create(
            owner.environmentName,
            owner.packageName,
            {
               ...(run.version !== null
                  ? { versionId: VersionRef.of(run.version) }
                  : {}),
               ...(Array.isArray(metadata.sourceNames)
                  ? { sourceNames: metadata.sourceNames as string[] }
                  : {}),
               forceRefresh: metadata.forceRefresh === true,
               reseed: metadata.reseed === true,
               trigger: firedByScheduler(run) ? "scheduler" : "on_demand",
               resumeOf: run.id,
            },
         );
      } catch (err) {
         // One attempt: a create that is refused is not offered again.
         await this.mark(run, { [RESUME_SKIPPED_KEY]: "refused" });
         logger.warn("Could not resume an interrupted run", {
            runId: run.id,
            packageName: owner.packageName,
            versionId: run.version,
            code: errorCodeOf(err),
         });
         return;
      }
      if (firedByScheduler(run)) admission?.resumed(resumed, owner);
      await this.mark(run, { [RESUMED_BY_KEY]: resumed.id });
      logger.info("Resumed an interrupted run", {
         runId: run.id,
         resumedBy: resumed.id,
         packageName: owner.packageName,
         versionId: run.version,
      });
   }

   /** Offer `owner`'s held resume again once the admission may take it. */
   private hold(owner: { environmentName: string; packageName: string }): void {
      this.held.set(
         `${owner.environmentName}\u0000${owner.packageName}`,
         owner,
      );
      if (this.timer) return;
      this.timer = setInterval(() => {
         const owners = [...this.held.values()];
         this.held.clear();
         if (owners.length === 0) {
            clearInterval(this.timer);
            this.timer = undefined;
            return;
         }
         for (const o of owners) {
            void this.resumePackage(o.environmentName, o.packageName);
         }
      }, this.config.retryMs ?? 60_000);
      (this.timer as { unref?: () => void }).unref?.();
   }

   /** Merge `fields` into `run`'s metadata. Best-effort, logged. */
   private async mark(
      run: Materialization,
      fields: Record<string, unknown>,
   ): Promise<void> {
      try {
         const store = this.deps.store();
         const current = await store.getMaterializationById(run.id);
         if (!current) return;
         await store.updateMaterialization(run.id, {
            metadata: { ...(current.metadata ?? {}), ...fields },
         });
      } catch (err) {
         logger.warn("Could not record what became of an interrupted run", {
            runId: run.id,
            code: errorCodeOf(err),
         });
      }
   }
}

/**
 * The tables the run a resume resumes had swapped into place: its stored
 * targets recorded `swapped`, with their entries.
 */
export type ResumedTargets = readonly MaterializationTarget[];

/** Read {@link ResumedTargets} of run `resumeOf`. */
export async function resumedTargetsOf(
   store: Pick<RunStore, "listMaterializationTargets">,
   resumeOf: string,
): Promise<ResumedTargets> {
   return (await store.listMaterializationTargets(resumeOf)).filter(
      (t) =>
         t.kind === "stored" &&
         t.phase === "swapped" &&
         t.entry !== null &&
         t.generation !== null,
   );
}

/**
 * The entry of the table the run being resumed already swapped into place
 * for `instruction`, to commit again rather than build: the same generation
 * of the same address into the same table, which the table's build stamp
 * still names (a dialect whose marks Publisher cannot read takes the record
 * alone). Undefined when it must be built: no such record, a table rebuilt,
 * dropped or unreadable since.
 */
export async function keptByResume(args: {
   resumed: ResumedTargets | undefined;
   instruction: Pick<BuildInstruction, "physicalTableName" | "generation">;
   /** The content address the build is at, which its stamp names. */
   address: string;
   connection: Pick<MalloyConnection, "runSQL" | "dialectName">;
}): Promise<ManifestEntry | undefined> {
   const { instruction, address } = args;
   // Exactly as recorded, as the run store matches a re-send's record.
   const target = args.resumed?.find(
      (t) =>
         t.address === address &&
         t.physicalTableName === instruction.physicalTableName,
   );
   if (!target || target.generation !== instruction.generation) {
      return undefined;
   }
   const stamp = await readBuildStamp(
      databaseTableSite(args.connection),
      instruction.physicalTableName,
   );
   if (
      stamp !== "unsupported" &&
      !(
         typeof stamp === "object" &&
         stampNames(stamp, address, target.generation) &&
         (stamp.run === undefined || stamp.run === target.materializationId)
      )
   ) {
      return undefined;
   }
   return {
      ...(target.entry as unknown as ManifestEntry),
      reused: RESUMED,
   };
}
