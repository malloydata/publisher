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
 * one actor that settles its tables. A run the scheduler fired resumes as a
 * scheduled run; a fire that meets it is held behind it, as behind any run.
 * Nothing is resumed once a shutdown has begun ({@link RunResumer.stop}).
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
import { VersionRef } from "../../core/identity";
import type { RunStore } from "../host";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import { readRunHistory } from "./run_history";
import { type BuildStamp, stampNames } from "./table_mark_sql";
import { readBuildStamp } from "./table_ownership";
import { databaseTableSite } from "./table_site";
import { isOpenTarget } from "./target_repair";

/** On a resume: the run it resumes. */
export const RESUME_OF_KEY = "resumeOf";
/** On an interrupted run: the run that resumed it. */
const RESUMED_BY_KEY = "resumedBy";
/** On an interrupted run: why it was not resumed ({@link ResumeSkip}). */
const RESUME_SKIPPED_KEY = "resumeSkipped";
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
type ResumeSkip =
   | "host_instructed"
   | "repeated"
   | "superseded"
   | "nothing_recorded"
   | "refused";

/** What becomes of one interrupted run at a load. */
type ResumeDecision =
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
   if (run.mode === "orchestrated") {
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
interface RunResumerDeps {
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
   /** True once a shutdown has interrupted the runs: nothing more is resumed. */
   stopping(): boolean;
   /**
    * `fn` under the package's locks, the run lock then the table lock, which
    * a reclaim of swept runs holds while it rewrites their metadata
    * (Reclaimer.reclaimSweptRunTables): a mark taken under them loses no
    * write of the reclaim's, nor the reclaim one of the mark's.
    */
   underPackageLocks<T>(
      environmentName: string,
      packageName: string,
      fn: () => Promise<T>,
   ): Promise<T>;
}

/** How the resumer is set: off until main_server.ts reads the setting. */
export interface ResumeConfig {
   /** `materialization.resumeOnBoot`. */
   enabled: boolean;
}

/** The scheduler's runs, as their metadata names them. */
function firedByScheduler(run: Materialization): boolean {
   return run.trigger === "scheduler";
}

/** Resumes each package's interrupted standalone runs, once. */
export class RunResumer {
   private config: ResumeConfig = { enabled: false };
   /** One pass per package at a time: two loads never resume one run twice. */
   private readonly passes = new Map<string, Promise<void>>();
   /**
    * Set as a shutdown begins, before it drains the runs in flight: a
    * resume created then would be interrupted at once, and recorded as a
    * resume interrupted in turn.
    */
   private stopped = false;

   constructor(private readonly deps: RunResumerDeps) {}

   configure(config: ResumeConfig): void {
      this.config = config;
   }

   get enabled(): boolean {
      return this.config.enabled;
   }

   /** A shutdown has begun: nothing more is resumed. */
   stop(): void {
      this.stopped = true;
   }

   private get halted(): boolean {
      return this.stopped || this.deps.stopping();
   }

   /**
    * Resume what `packageName`'s interrupted runs owe, recording why for
    * each it does not resume. Never throws.
    */
   resumePackage(environmentName: string, packageName: string): Promise<void> {
      if (!this.config.enabled || this.halted) {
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
         if (this.halted) return;
         if (settledForResume(run)) continue;
         const targets = await store.listMaterializationTargets(run.id);
         const decision = resumeDecision(run, history, targets);
         if (!decision || decision.kind === "wait") continue;
         if (decision.kind === "skip") {
            await this.skip(run, decision.reason, {
               environmentName,
               packageName,
            });
            continue;
         }
         await this.resume(run, { environmentName, packageName });
      }
   }

   /** Record why `run` is not resumed; a repeated interruption is not retryable. */
   private async skip(
      run: Materialization,
      reason: ResumeSkip,
      owner: { environmentName: string; packageName: string },
   ): Promise<void> {
      await this.mark(run, owner, {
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
      const metadata = run.metadata ?? {};
      // Read again at the last moment: a shutdown that began meanwhile
      // would interrupt the resume as it is created.
      if (this.halted) return;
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
         // A create the shutdown stopped as it began is not a refusal: the
         // next boot decides.
         if (this.halted) return;
         // One attempt: a create that is refused is not offered again.
         await this.mark(run, owner, { [RESUME_SKIPPED_KEY]: "refused" });
         logger.warn("Could not resume an interrupted run", {
            runId: run.id,
            packageName: owner.packageName,
            versionId: run.version,
            code: errorCodeOf(err),
         });
         return;
      }
      await this.mark(run, owner, { [RESUMED_BY_KEY]: resumed.id });
      logger.info("Resumed an interrupted run", {
         runId: run.id,
         resumedBy: resumed.id,
         packageName: owner.packageName,
         versionId: run.version,
      });
   }

   /**
    * Merge `fields` into `run`'s metadata, read and written under the
    * package's locks ({@link RunResumerDeps.underPackageLocks}). Never
    * called while the resumer holds them: the resume's create takes the
    * run lock. It may wait behind another holder, such as the resumed
    * run's own reclaim. Best-effort, logged.
    */
   private async mark(
      run: Materialization,
      owner: { environmentName: string; packageName: string },
      fields: Record<string, unknown>,
   ): Promise<void> {
      try {
         await this.deps.underPackageLocks(
            owner.environmentName,
            owner.packageName,
            async () => {
               const store = this.deps.store();
               const current = await store.getMaterializationById(run.id);
               if (!current) return;
               await store.updateMaterialization(run.id, {
                  metadata: { ...(current.metadata ?? {}), ...fields },
               });
            },
         );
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

/** The record of the table the run being resumed swapped in for `instruction`. */
function resumedTargetOf(
   resumed: ResumedTargets | undefined,
   instruction: Pick<BuildInstruction, "physicalTableName" | "generation">,
   address: string,
): MaterializationTarget | undefined {
   // Exactly as recorded, as the run store matches a re-send's record.
   const target = resumed?.find(
      (t) =>
         t.address === address &&
         t.physicalTableName === instruction.physicalTableName,
   );
   return target && target.generation === instruction.generation
      ? target
      : undefined;
}

/**
 * The entry of the table the run being resumed already swapped into place
 * for `instruction`, to commit again rather than build: the same generation
 * of the same address into the same table, which the table's build stamp
 * still names (a dialect whose marks Publisher cannot read takes the record
 * alone), over no upstream this run built again. The stamp must be of this
 * record's build, as a host's may have the same address and generation.
 * Undefined when it must be built: no such record, a table rebuilt, dropped
 * or unreadable since, or an upstream built in this run (the table was built
 * over its old copy).
 */
export async function keptByResume(args: {
   resumed: ResumedTargets | undefined;
   instruction: Pick<BuildInstruction, "physicalTableName" | "generation">;
   /** The content address the build is at, which its stamp names. */
   address: string;
   connection: Pick<MalloyConnection, "runSQL" | "dialectName">;
   /** A stored table this source reads was built in this run. */
   upstreamBuilt: boolean;
}): Promise<ManifestEntry | undefined> {
   const { instruction, address } = args;
   const target = resumedTargetOf(args.resumed, instruction, address);
   if (!target || args.upstreamBuilt) return undefined;
   const stamp = await readBuildStamp(
      databaseTableSite(args.connection),
      instruction.physicalTableName,
   );
   if (
      stamp !== "unsupported" &&
      !(
         typeof stamp === "object" &&
         stampNames(stamp, address, target.generation!) &&
         (stamp.run === undefined || stamp.run === target.materializationId) &&
         // A run a host instructed is not resumed, so its build is another's.
         stamp.host !== true &&
         !stampedAfter(stamp, target.entry?.builtAt)
      )
   ) {
      return undefined;
   }
   return {
      ...(target.entry as unknown as ManifestEntry),
      reused: RESUMED,
   };
}

/** Whether `stamp` was written after the build that finished at `builtAt`, whose own is not. */
function stampedAfter(stamp: BuildStamp, builtAt: unknown): boolean {
   return (
      stamp.at !== undefined &&
      typeof builtAt === "string" &&
      stamp.at * 1000 > Date.parse(builtAt)
   );
}

/**
 * The generation a resume builds `instruction`'s table at when it does not
 * keep it ({@link keptByResume}): one past the generation the run it resumes
 * swapped in, which the minter handed out again so the table could be kept
 * (run_instructions.ts, `resumedGenerations`) and which was then the newest
 * at the address, so the next is free. Undefined for any other build, which
 * builds at the generation it was given.
 */
export function generationPastResumed(
   resumed: ResumedTargets | undefined,
   instruction: Pick<BuildInstruction, "physicalTableName" | "generation">,
   address: string,
): number | undefined {
   const target = resumedTargetOf(resumed, instruction, address);
   return target ? target.generation! + 1 : undefined;
}
