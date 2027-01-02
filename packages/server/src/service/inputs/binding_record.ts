// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The binding record a host pushes to a published version (docs/inputs.md,
 * §3, "The binding record"): `{generation, handles}`, the same object a
 * placement and a manifest bind carry as `bindingRecord`. `generation`
 * is the host's, a monotonic integer per version: a push no newer than the
 * one applied is stale and applies nothing.
 *
 * In this release a handle's verdict is a flag: refused, or bound again
 * (`healed`), applied with no reload and no recompile. A binding-target
 * change (a `target` other than the relation the handle resolves to now) is
 * refused with 400: the re-path it needs (§3, "a rebind is treated like a
 * republish") is not built yet.
 *
 * Pure: reads only what it is handed.
 */

import { BadRequestError } from "../../errors";
import { redactSecrets } from "../../redaction";
import { inputKey } from "../model/ir/column_reads";
import type { LoadFinding } from "./binding_check";
import type { InputContract, VersionContract } from "./contract";
import type { InputVerdict } from "./refusal";
import { markRecorded } from "./verdict";

/** One handle of a pushed binding record. */
/**
 * The handle prefix reserved for built tables (a stored table, rollup or
 * extract, named `stored:<content address>`), which will become handles of
 * the one binding store in a later release. A pushed or placed binding record
 * may not name one.
 */
export const BUILT_TABLE_HANDLE_PREFIX = "stored:";

interface BindingRecordHandle {
   connectionName: string;
   handle: string;
   verdict: "bound" | "refused";
   reason: "runtime-default" | "healed" | "refused";
   /** The relation the handle is bound to; only its current one in this release. */
   target?: string;
   /** With `refused`: the findings that refused it. */
   findings?: LoadFinding[];
}

/** A binding record, as a push, a placement and a manifest bind carry it. */
export interface BindingRecord {
   generation: number;
   handles: BindingRecordHandle[];
}

const FINDING_SCOPES = new Set([
   "package",
   "model",
   "source",
   "extract",
   "field",
]);
const FINDING_CAUSES = new Set([
   "model_text",
   "origin",
   "connection",
   "contract",
]);
const FINDING_PHASES = new Set(["load", "query"]);
/** Reasons a host may push in this release: the runtime binds every handle. */
const BOUND_REASONS = new Set(["runtime-default", "healed"]);
const ALL_REASONS = new Set([
   "fixture",
   "provider",
   "environment",
   "runtime-default",
   "refused",
   "healed",
]);

type Obj = Record<string, unknown>;

function isObj(value: unknown): value is Obj {
   return value !== null && typeof value === "object" && !Array.isArray(value);
}

function nonEmptyString(value: unknown): value is string {
   return typeof value === "string" && value.length > 0;
}

/**
 * `body` as a binding record, or a 400 naming what is wrong. `name` is what
 * the message calls it (`The body`, `` `bindingRecord` ``).
 */
export function parseBindingRecord(
   body: unknown,
   name = "The body",
): BindingRecord {
   const refuse = (why: string): never => {
      throw new BadRequestError(`${name} ${why}`);
   };
   if (!isObj(body)) {
      return refuse(
         "must be an object: `{generation, handles: [{connectionName, handle, verdict, reason, target?, findings?}]}`.",
      );
   }
   const unknownKeys = Object.keys(body).filter(
      (k) => k !== "generation" && k !== "handles",
   );
   if (unknownKeys.length > 0) {
      refuse(
         `takes only \`generation\` and \`handles\`; it names ${unknownKeys.map((k) => JSON.stringify(k)).join(", ")}.`,
      );
   }
   const generation = body.generation;
   if (
      typeof generation !== "number" ||
      !Number.isSafeInteger(generation) ||
      generation < 0
   ) {
      refuse("needs `generation`, a non-negative integer.");
   }
   if (!Array.isArray(body.handles)) {
      refuse("needs `handles`, an array.");
   }
   const seen = new Set<string>();
   const handles = (body.handles as unknown[]).map((entry, i) => {
      const at = `\`handles[${i}]\``;
      if (!isObj(entry)) return refuse(`has ${at} that is not an object.`);
      const { connectionName, handle, verdict, reason, target, findings } =
         entry;
      if (!nonEmptyString(connectionName) || !nonEmptyString(handle)) {
         return refuse(
            `has ${at} without a \`connectionName\` and \`handle\`.`,
         );
      }
      // Reserved now, so built tables can later be handles of the one
      // binding store without breaking a host that pushes records today.
      if (handle.startsWith(BUILT_TABLE_HANDLE_PREFIX)) {
         return refuse(
            `names handle ${handle} in ${at}, under the prefix \`${BUILT_TABLE_HANDLE_PREFIX}\`, which is reserved for built tables.`,
         );
      }
      const key = inputKey(connectionName, handle);
      if (seen.has(key)) {
         return refuse(`names handle ${handle} on ${connectionName} twice.`);
      }
      seen.add(key);
      if (verdict !== "bound" && verdict !== "refused") {
         return refuse(
            `has ${at} whose \`verdict\` is not \`bound\` or \`refused\`.`,
         );
      }
      if (typeof reason !== "string" || !ALL_REASONS.has(reason)) {
         return refuse(
            `has ${at} whose \`reason\` is not one of fixture, provider, environment, runtime-default, refused, healed.`,
         );
      }
      if (verdict === "refused" && reason !== "refused") {
         return refuse(
            `has ${at}: a refused handle's \`reason\` is \`refused\`.`,
         );
      }
      if (verdict === "bound" && !BOUND_REASONS.has(reason)) {
         return refuse(
            reason === "refused"
               ? `has ${at}: a bound handle's \`reason\` is not \`refused\`.`
               : `has ${at} with \`reason\` ${reason}: only the runtime binds a handle in this release (\`runtime-default\` or \`healed\`).`,
         );
      }
      if (target !== undefined && !nonEmptyString(target)) {
         return refuse(`has ${at} whose \`target\` is not a non-empty string.`);
      }
      let parsedFindings: LoadFinding[] | undefined;
      if (verdict === "refused") {
         if (!Array.isArray(findings) || findings.length === 0) {
            return refuse(
               `has ${at}: a refused handle carries \`findings\`, the findings that refused it.`,
            );
         }
         parsedFindings = findings.map((f, j) =>
            parseFinding(
               f,
               `${at}.findings[${j}]`,
               connectionName,
               handle,
               refuse,
            ),
         );
      } else if (findings !== undefined) {
         if (!Array.isArray(findings) || findings.length > 0) {
            return refuse(`has ${at}: a bound handle carries no \`findings\`.`);
         }
      }
      return {
         connectionName,
         handle,
         verdict,
         reason,
         ...(target !== undefined ? { target } : {}),
         ...(parsedFindings ? { findings: parsedFindings } : {}),
      } as BindingRecordHandle;
   });
   return { generation: generation as number, handles };
}

/** An RFC 3339 date-time with a zone (`date-time` in the API). */
const ISO_DATE_TIME =
   /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$/;

/** One pushed finding: an error in the shared finding shape, about `handle`. */
function parseFinding(
   value: unknown,
   at: string,
   connectionName: string,
   handle: string,
   refuse: (why: string) => never,
): LoadFinding {
   if (!isObj(value)) return refuse(`has ${at} that is not a finding object.`);
   const { id, scope, cause, code, severity, message, why, phase, detectedAt } =
      value;
   if (
      !nonEmptyString(id) ||
      !nonEmptyString(code) ||
      !nonEmptyString(message) ||
      typeof why !== "string" ||
      !nonEmptyString(detectedAt) ||
      typeof scope !== "string" ||
      !FINDING_SCOPES.has(scope) ||
      typeof cause !== "string" ||
      !FINDING_CAUSES.has(cause) ||
      typeof phase !== "string" ||
      !FINDING_PHASES.has(phase)
   ) {
      return refuse(
         `has ${at} that is not a finding: it needs \`id\`, \`scope\`, \`cause\`, \`code\`, \`severity\`, \`message\`, \`why\`, \`phase\` and \`detectedAt\`, as \`GET …/inputs\` answers them.`,
      );
   }
   if (severity !== "error") {
      return refuse(
         `has ${at} whose \`severity\` is not \`error\`: only an error refuses.`,
      );
   }
   // A date-time, as `LoadFinding.detectedAt` answers it on `GET …/inputs`.
   if (
      !ISO_DATE_TIME.test(detectedAt) ||
      Number.isNaN(Date.parse(detectedAt))
   ) {
      return refuse(
         `has ${at} whose \`detectedAt\` is not an RFC 3339 date-time, such as 2026-12-12T00:00:00.000Z.`,
      );
   }
   const location = isObj(value.location) ? value.location : undefined;
   return {
      id,
      scope,
      cause,
      code,
      severity,
      message,
      why,
      phase,
      detectedAt,
      ...(location && typeof location.sourceName === "string"
         ? { location: { sourceName: location.sourceName } }
         : {}),
      // Operator detail is this server's: only the handle it is about.
      detail: { connection: connectionName, virtualName: handle },
   } as LoadFinding;
}

/** A handle as `GET …/inputs` lists it ({@link shownInputRow}). */
const shown = (handle: string): string => redactSecrets(handle, "operator");

/** The input that `GET …/inputs` lists under the masked handle `h` names. */
function listedAs(
   { inputs }: VersionContract,
   { connectionName, handle }: BindingRecordHandle,
): InputContract | undefined {
   const same = inputs.filter(
      (i) => i.connectionName === connectionName && shown(i.handle) === handle,
   );
   if (same.length > 1) {
      throw new BadRequestError(
         `Handle ${handle} on ${connectionName} is that of more than one input of the version, as the listed handle has a part masked: name each by its exact handle.`,
      );
   }
   return same[0];
}

/**
 * The verdicts `record` sets on a version whose contract is `contract`, or a
 * 400: every handle it names must be one the contract holds, and a
 * `target` must be the relation the handle resolves to now (in this release
 * the handle itself, read as a table path, or the table that its name is
 * followed to), since a binding-target change
 * is not available yet. Handles the record does not name are left as they
 * are.
 */
export function recordVerdicts(
   record: BindingRecord,
   contract: VersionContract | undefined,
   at: Date,
   /** Where the input is read now. */
   placesOf: (input: InputContract) => readonly string[] = ({ handle }) => [
      handle,
   ],
): Map<string, InputVerdict> {
   if (!contract) {
      throw new BadRequestError(
         "This version has no input contract, so it holds no handle a binding record can name.",
      );
   }
   const inputs = new Map(
      contract.inputs.map((i) => [inputKey(i.connectionName, i.handle), i]),
   );
   const named = record.handles.map((h) => ({
      h,
      input:
         inputs.get(inputKey(h.connectionName, h.handle)) ??
         listedAs(contract, h),
   }));
   const unknown = named.filter(({ input }) => !input).map(({ h }) => h);
   if (unknown.length > 0) {
      throw new BadRequestError(
         `The version reads no handle ${unknown
            .map((h) => `${shown(h.handle)} on ${h.connectionName}`)
            .join(
               ", ",
            )}: a binding record names only the handles its \`GET …/inputs\` lists.`,
      );
   }
   const verdicts = new Map<string, InputVerdict>();
   for (const { h, input } of named) {
      if (!input) continue;
      const { handle } = input;
      const key = inputKey(h.connectionName, handle);
      if (verdicts.has(key)) {
         throw new BadRequestError(
            `The binding record names handle ${shown(handle)} on ${h.connectionName} twice.`,
         );
      }
      if (h.target !== undefined) {
         const places = input.kind === "table" ? placesOf(input) : [];
         const [current] = places;
         if (!places.some((at) => h.target === at || h.target === shown(at))) {
            throw new BadRequestError(
               `A binding-target change (handle ${shown(handle)} on ${h.connectionName} to ${shown(h.target)}) is not available in this release: a handle stays bound to the relation it resolves to now${current !== undefined ? ` (${shown(current)})` : ""}, and only its refused flag changes.`,
            );
         }
      }
      verdicts.set(
         key,
         markRecorded({
            connectionName: h.connectionName,
            handle,
            verdict: h.verdict,
            reason: h.reason,
            // What is looked up later is looked up by the exact handle.
            findings: (h.findings ?? []).map((f) => ({
               ...f,
               detail: { ...f.detail, virtualName: handle },
            })),
            at: at.toISOString(),
         }),
      );
   }
   return verdicts;
}
