// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Captures a version that is being published, whose row is not in the store yet, or a
 * package that has no version: reads what the files ask for and compiles them. It
 * writes no row. For a publish it answers what the one commit that makes the version
 * writes of the contract.
 */

import {
   BadRequestError,
   InputsRefusedError,
   ModelCompilationError,
} from "../../errors";
import type {
   PublishedContract,
   Version,
} from "../../storage/DatabaseInterface";
import type { StartingEnvironment } from "../environment/environment";
import {
   connectionsNotOpened,
   isRefusedOutright,
   type VersionCapture,
} from "../compile/saves/version_capture";
import type { FileLeftOut } from "../materialization";
import { UNVERSIONED } from "../core/identity";
import { finishFinding, type FindingDraft } from "../inputs/binding_check";
import { redactSecrets } from "../../redaction";
import type { MissingInput } from "../inputs/capture";
import { withPart } from "../inputs/capture_requests";
import { keepsUntyped, type VersionContract } from "../inputs/contract";
import type { ReadContract } from "../inputs/named_contract";
import {
   connectionRefused,
   inputRefused,
   refusedFindings,
   newlyMissing,
   throwIfBusy,
} from "../inputs/missing_inputs";
import { captureByManifest } from "./capture_by_manifest";
import { savedIn } from "./capture_kept";
import { captureSaves, type CaptureWith } from "./capture_saves";
import { madeVersion, type VersionAtStart } from "./kept_contracts";

interface NewCapture {
   /** Its file is on disk. */
   version: VersionAtStart;
   missing: readonly MissingInput[];
   /** See {@link VersionState}. */
   unconfigured?: ReadonlyMap<string, string>;
   /** What the commit writes. */
   commit: PublishedContract;
}

/**
 * It is refused for what its models declare, and, unless it is accepted, for an input
 * that cannot be read or a file that does not compile. An accepted one answers with the
 * rest, and what it lacks is read later.
 */
export async function captureNew(
   environment: StartingEnvironment,
   /** As it will be. */
   row: Version,
   {
      named,
      accepted,
      ...given
   }: CaptureWith & {
      folder: string;
      /** The contract that its host names. */
      named?: ReadContract;
      /**
       * Its host accepted it before, as the request says it: with `strict=false`, or
       * with no `strict` and what only a placement names (docs/inputs.md, §4).
       */
      accepted: boolean;
   },
): Promise<NewCapture> {
   const { versionId } = row;
   // Its addresses do not move, whoever names it now.
   const isBefore =
      named !== undefined &&
      keepsUntyped(versionId, { contract: named.contract });
   const made =
      accepted && !named
         ? await captureByManifest(environment, row, {
              ...given,
              namedFile: undefined,
              background: false,
              isJudged: "openable",
           })
         : {
              isDecided: true,
              ...(await captureSaves(environment, row, {
                 ...given,
                 file: named?.contract,
                 namedFile: named?.hash,
                 published: isBefore ? "before" : accepted ? "since" : "now",
                 background: false,
                 isJudged: accepted ? "openable" : "whole",
              })),
           };
   if (!("refused" in made)) refuseOutright(environment, row, made.captured);
   if (!accepted && !("refused" in made)) throwIfBusy(made.captured.missing);
   const refused =
      "refused" in made
         ? made.refused
         : accepted
           ? []
           : refusedFindings(made.captured.missing);
   if ("refused" in made || refused.length > 0) {
      const said = {
         what: "The version is not published",
         or: " Or publish without strict.",
         suggestions: [
            "The findings say what could not be read, and why. Correct that, and publish again.",
            "Published without strict, the version is accepted: what reads those inputs answers once they can be read.",
         ],
      };
      const error = inputsRefused(environment, row, refused, said);
      if ("refused" in made && made.withFiles) {
         error.withFiles = inputsRefused(
            environment,
            row,
            made.withFiles,
            said,
         );
      }
      throw error;
   }
   const { captured, inputsHash } = made;
   const { saves, known, fileHeldAll, missing, requests } = captured;
   const contract = made.isDecided ? captured.contract : undefined;
   refuseText(
      accepted ? [] : saves.made,
      [made.invalidExplores, ...made.refusals].filter(Boolean),
   );
   return {
      version: madeVersion(environment, row, {
         contract: known,
         inputsHash,
         written: made.written,
         isNamed: named !== undefined && contract === undefined,
         refusedBefore: new Map(),
      }),
      missing,
      commit: {
         ...(named &&
            (contract === undefined
               ? {
                    namedContract: {
                       file: named.text,
                       hash: named.hash,
                       location: named.recordedLocation,
                       inputsHash: fileHeldAll ? inputsHash : null,
                    },
                 }
               : { contractLocation: named.recordedLocation })),
         ...(contract === undefined
            ? {
                 captureRequests: withPart(requests, {
                    contract: captured.knownText,
                    inputsHash,
                    saved: savedIn(captured),
                    missing,
                 }),
              }
            : {
                 wholeContract: {
                    text: contract,
                    inputsHash,
                    capturedAt: new Date(),
                    requests,
                 },
              }),
      },
   };
}

/** The refusal of what reads inputs that could not be read. */
function inputsRefused(
   { environmentName }: StartingEnvironment,
   { packageName, versionId }: Version,
   refused: readonly FindingDraft[],
   {
      what,
      since = "what it reads could not be read",
      or,
      suggestions,
   }: { what: string; since?: string; or: string; suggestions: string[] },
): InputsRefusedError {
   const at = new Date();
   const where = {
      environment: environmentName,
      package: packageName,
      ...(versionId !== UNVERSIONED && { versionId }),
   };
   const findings = refused.map((each) => finishFinding(each, where, at));
   return new InputsRefusedError(findings, {
      // `/status` shows the message alone, so it says why too.
      message: `${what}, since ${since} (${findings.length} ${findings.length === 1 ? "error" : "errors"}): ${findings
         .map(({ message, code, why }) => `${message} (${code}) ${why}`)
         .join(" ")}${or}`,
      suggestions,
   });
}

/**
 * Throws for what refuses each publish, accepted or not: what Publisher or the
 * compiler does not take of what the version reads. An accepted one goes on without
 * what a database could not give now.
 */
function refuseOutright(
   environment: StartingEnvironment,
   row: Version,
   captured: VersionCapture,
): void {
   if (!isRefusedOutright(captured)) return;
   const { saves, missing } = captured;
   for (const { unconfigured } of saves.made) {
      if (unconfigured) throw new ModelCompilationError(unconfigured);
   }
   const forbidden = missing.filter(({ isForbidden }) => isForbidden);
   throw inputsRefused(environment, row, forbidden.map(inputRefused), {
      what: "The version is not published",
      since: "what it reads is not allowed",
      or: "",
      suggestions: [
         "The findings say what Publisher does not allow. Change that, and publish again.",
      ],
   });
}

/**
 * The files that a run goes without, each with why: one that reads what could not be
 * read, and one whose text does not compile. Throws, for the run to be tried again,
 * where a database had no room or was not reached: the files are not at fault then.
 */
export function leftOutOfRun({
   saves,
   missing,
}: Pick<VersionCapture, "saves" | "missing">): FileLeftOut[] {
   if (saves.made.some(({ state }) => state === "refused"))
      throwIfBusy(missing);
   return saves.made.flatMap((file): FileLeftOut[] =>
      file.state === "failed"
         ? [
              {
                 path: file.path,
                 why: file.failed.message,
                 doesNotCompile: true,
                 canRetry: false,
              },
           ]
         : file.state === "refused"
           ? [
                {
                   path: file.path,
                   doesNotCompile: false,
                   ...whyRefused(file.inputs, missing),
                },
             ]
           : [],
   );
}

/** What of `asked`, the inputs of a file that has no save, could not be read, and why. */
function whyRefused(
   asked: Extract<
      VersionCapture["saves"]["made"][number],
      { state: "refused" }
   >["inputs"],
   missing: readonly MissingInput[],
): Pick<FileLeftOut, "why" | "canRetry"> {
   const columns = missing.filter(({ lacks }) => lacks !== "types");
   const of = (input: (typeof asked)[number]) => {
      const there = columns.filter(
         (c) => c.connectionName === input.connection,
      );
      const text =
         input.kind === "table"
            ? input.name
            : input.kind === "sql"
              ? input.sql
              : undefined;
      const same = there.filter((c) => c.asked === text);
      return same.length > 0 ? same : there;
   };
   const read = [...new Set(asked.flatMap(of))];
   // What an extract reads comes before the target that it writes.
   const findings = [
      ...refusedFindings(
         read.filter((c) => !c.isExtractTarget),
         "run",
      ),
      ...read.filter((c) => c.isExtractTarget).map(targetNotKnown),
   ];
   const names = asked
      .filter((input) => of(input).length === 0)
      .map(({ connection }) => JSON.stringify(connection));
   const why = [
      ...findings.map(
         ({ message, code, why }) => `${message} (${code}) ${why}`,
      ),
      ...(names.length > 0
         ? [
              `Connection ${[...new Set(names)].sort().join(", ")} is not configured, or cannot be opened.`,
           ]
         : []),
   ].join(" ");
   return { why, canRetry: !read.some(({ isForbidden }) => isForbidden) };
}

/** Of a run: no copy of the extract need be restored, for its query is what fails. */
const targetNotKnown = (input: MissingInput): FindingDraft => ({
   ...inputRefused(input),
   message: `The columns of extract target ${JSON.stringify(redactSecrets(input.asked, "operator"))} on connection ${input.connectionName} are not known.`,
   why: `The query of its extract does not compile. ${input.detail ?? ""}`.trim(),
});

/** Throws for a file whose text does not compile, and for `refusals`, which no load serves. */
function refuseText(
   files: VersionCapture["saves"]["made"],
   refusals: readonly string[],
): void {
   for (const file of files) {
      if (file.state !== "failed") continue;
      const { status, ...told } = file.failed;
      throw status === 400
         ? new BadRequestError(told.message)
         : new ModelCompilationError(told);
   }
   if (refusals.length > 0) throw new BadRequestError(refusals.join("\n"));
}

/**
 * Captures a package that has no version, from its folder as it is now. It has no
 * contract: what the capture read is kept in memory alone, by whoever asked. A text
 * that does not compile refuses it.
 */
export async function captureUnversioned(
   environment: StartingEnvironment,
   row: Version,
   {
      known: file,
      lackedBefore,
      unconfiguredBefore,
      unopenedBefore,
      background = false,
      forRun = false,
      ...given
   }: CaptureWith & {
      folder: string;
      /** What an earlier capture read, which this one does not read again. */
      known?: VersionContract;
      /**
       * What the one that answers now lacks, if there is one: that one stays when
       * anything more cannot be read. Else only the files that read it are refused.
       */
      lackedBefore?: readonly MissingInput[];
      /** The files of that one which name a connection that is not configured. */
      unconfiguredBefore?: ReadonlyMap<string, string>;
      /** The connections that did not open for that one. */
      unopenedBefore?: readonly string[];
      /** It goes behind the loads. */
      background?: boolean;
      /** A run builds of it, and goes without the files that read what is not there. */
      forRun?: boolean;
   },
): Promise<
   NewCapture & {
      contract: VersionContract;
      /** Of a run. */
      leftOut: FileLeftOut[];
   }
> {
   const made = await captureSaves(environment, row, {
      ...given,
      file,
      namedFile: undefined,
      published: "since",
      background,
      isJudged: "whole",
   });
   if ("refused" in made) {
      throw new Error("Only a new publish is refused for what it reads.");
   }
   const { captured, inputsHash } = made;
   const { saves, missing, known } = captured;
   refuseText(saves.made, made.refusals);
   const leftOut = forRun ? leftOutOfRun(captured) : [];
   for (const { path, unconfigured } of lackedBefore ? saves.made : []) {
      if (unconfigured && !unconfiguredBefore?.has(path)) {
         throw new ModelCompilationError(unconfigured);
      }
   }
   const more = lackedBefore ? newlyMissing(missing, lackedBefore) : [];
   const unopened = lackedBefore
      ? connectionsNotOpened(saves).filter(
           ({ connectionName }) => !unopenedBefore?.includes(connectionName),
        )
      : [];
   throwIfBusy([...more, ...unopened]);
   const refused = [
      ...refusedFindings(more, "reload"),
      ...unopened.map(({ connectionName, detail }) =>
         connectionRefused(connectionName, detail),
      ),
   ];
   if (refused.length > 0) {
      throw inputsRefused(environment, row, refused, {
         what: "The package is not loaded again, and answers as before",
         or: "",
         suggestions: [
            "The findings say what could not be read, and why. Correct that, and reload the package.",
         ],
      });
   }
   return {
      version: madeVersion(environment, row, {
         contract: known,
         inputsHash,
         written: made.written,
         isNamed: false,
         refusedBefore: new Map(),
      }),
      contract: known,
      leftOut,
      missing,
      unconfigured: new Map(
         saves.made.flatMap(({ path, unconfigured }) =>
            unconfigured ? [[path, unconfigured.message] as const] : [],
         ),
      ),
      commit: {},
   };
}
