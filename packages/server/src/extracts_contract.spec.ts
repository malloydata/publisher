// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

/**
 * The extracts contract a control plane builds against ahead of the
 * implementation: the plan's `extract`, the build instruction's and the
 * manifest entry's `extract`, `/status` extracts, the finding codes, the path
 * report's `extract` kind and the `EXTRACT_*` 409 body. Both specs declare it
 * with the same components, bar each spec's own names for a table and its
 * destination (and v1's `tableId`), and no longer marked as in development; and
 * docs/extracts.md words every finding code with its class.
 */
const REPO_ROOT = resolve(import.meta.dir, "../../..");

type Schema = {
   type?: string | string[];
   description?: string;
   required?: string[];
   enum?: string[];
   pattern?: string;
   format?: string;
   readOnly?: boolean;
   minItems?: number;
   minimum?: number;
   deprecated?: boolean;
   $ref?: string;
   items?: Schema;
   allOf?: Schema[];
   properties?: Record<string, Schema>;
};

function schemasOf(file: string): Record<string, Schema> {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")).components
      .schemas as Record<string, Schema>;
}

const v0 = schemasOf("api-doc.yaml");
const v1 = schemasOf("api-doc.v1.yaml");
// LF, whatever the checkout: a Windows checkout's default core.autocrlf
// gives the file CRLF line endings, and the checks below split on lines.
const docs = readFileSync(
   resolve(REPO_ROOT, "docs/extracts.md"),
   "utf8",
).replace(/\r\n/g, "\n");

const IN_DEVELOPMENT = /in development|not yet emitted|not yet served/i;
const ADDRESS = "^[a-z0-9_]+__x[0-9a-f]{16}$";
const ref = (name: string) => `#/components/schemas/${name}`;
const keys = (schema: Schema) => Object.keys(schema.properties ?? {}).sort();
const sorted = (names: string[]) => [...names].sort();
const flat = (text: string | undefined) => (text ?? "").replace(/\s+/g, " ");
/** A target's form: a named query, a view of a source, or a query-shaped source. */
const TARGET_FORM = ["queryName", "sourceName", "viewName"];

/**
 * The components both specs declare alike. `ExtractInstruction` is compared
 * with its upstream channel masked (`maskUpstreamChannel`): v1 reads an
 * incremental build's base entry and a chained build's upstream entries from
 * the copy's serving entries (`Version.serving.entries`), while v0 passes them
 * on the instruction (`base.entry`, `upstreams`). Everything else in it must
 * still match.
 */
const SHARED = [
   "ExtractPlan",
   "ExtractInstruction",
   "ExtractManifestFields",
   "ExtractStatus",
   "ExtractFindingCode",
   "ExtractFinding",
   "ExtractFix",
   "ExtractEdit",
   "ExtractUnavailableDetails",
   "QueryPathExtract",
   "ExtractDescribeRequest",
   "ExtractDescribeColumn",
   "ExtractColumnRef",
   "ExtractDescription",
   "ExtractDescribedColumn",
   "ExtractNotice",
   "ExtractInto",
];

/**
 * A v1 component in v0's words: its table, destination, manifest and
 * plan-entry names, no `tableId`, and an instruction's `refresh` as v0's
 * `mode`.
 */
function inV0Words(schema: Schema, name: string): Schema {
   const copy = structuredClone(schema);
   delete copy.properties?.tableId;
   let text = JSON.stringify(copy);
   if (name === "ExtractInstruction") {
      text = text
         .replace('"refresh":{', '"mode":{')
         .replaceAll("`refresh` `incremental`", "`mode` `incremental`");
   }
   text = text
      // v1's activation gate reads the applied serving generation, where v0
      // compares a bound manifest's digest.
      .replaceAll(
         "AND the version's applied serving generation (`VersionStatus.serving.servingGeneration`) equals the one the host bound. The host hashes nothing: the entries travel inline in `Version.serving`, and a serving generation names exactly one serving state on a copy, since the same generation with other state is refused (`SERVING_GENERATION_STALE`); `servingStateHash` is there to confirm it.",
         "AND the version's bound-manifest digest (v0 `boundManifestDigest`, v1 `manifestBinding.digest`) equals the sha256 of the bytes the host wrote. The bound URI alone is not sufficient: a host that rewrites one URI in place cannot tell two builds apart by it.",
      )
      .replaceAll(
         "an incremental one in its base generation's table",
         "an incremental one in `base.entry`'s table",
      )
      .replaceAll(
         "v1 `Version.serving.entries: []`",
         "v1 an external manifest `[]`",
      )
      .replaceAll("tableName", "physicalTableName")
      .replaceAll("destinationName", "destination")
      .replaceAll("RunManifest", "BuildManifest")
      .replaceAll("target's `BuildPlanEntry`", "target's `PersistSourcePlan`");
   return JSON.parse(text) as Schema;
}

/**
 * A v0 component without its deprecated `extract.generation` alias (D-A),
 * which v1 never carried: the generation is the instruction's and the
 * entry's own there.
 */
function withoutV0Alias(schema: Schema, name: string): Schema {
   if (name !== "ExtractInstruction" && name !== "ExtractManifestFields") {
      return schema;
   }
   const copy = structuredClone(schema);
   if (copy.properties?.generation?.deprecated) {
      delete copy.properties.generation;
   }
   return JSON.parse(
      JSON.stringify(copy).replaceAll(
         "whose generation (`generation`, or its deprecated alias `extract.generation`) is not",
         "whose `generation` is not",
      ),
   ) as Schema;
}

/** A property of `schema`, looking through an `allOf`. */
function propertyOf(schema: Schema, name: string): Schema | undefined {
   return (
      schema.properties?.[name] ??
      schema.allOf?.map((s) => s.properties?.[name]).find(Boolean)
   );
}

/**
 * An `ExtractInstruction` with the one place v0 and v1 differ masked: how the
 * build gets its base and upstream entries. v0's `base.entry` and `upstreams`
 * properties go, `base` requires only its `generation`, and the description's
 * sentences about the channel become one placeholder on either side.
 */
function maskUpstreamChannel(schema: Schema, name: string): Schema {
   if (name !== "ExtractInstruction") return schema;
   const copy = structuredClone(schema);
   delete copy.properties?.upstreams;
   const base = copy.properties?.base;
   if (base) {
      delete base.properties?.entry;
      base.required = ["generation"];
      base.description = "<base>";
   }
   const mask = (text: string) =>
      flat(text)
         .replace(
            /`base\.entry`'s table \(|the base generation's table \(/,
            "<base-table> (",
         )
         .replace(
            /the table of (`base\.entry`|the base generation's entry), /,
            "the table of <base-entry>, ",
         )
         .replace(
            /it takes the next generation number\. .*? An incremental build always extends/,
            "it takes the next generation number. <channel> An incremental build always extends",
         )
         .replace(
            /`base\.entry\.extract\.snapshot`|the base entry's `extract\.snapshot`/,
            "<base-snapshot>",
         )
         .replace(
            /(Each echoed entry is checked|The entries a build reads are checked)\. .*? a head that is not that snapshot\./,
            "<checks>",
         );
   copy.description = mask(copy.description ?? "");
   return copy;
}

describe("the extracts contract", () => {
   it("v0 and v1 declare the same extract components, bar each spec's table names", () => {
      for (const name of SHARED) {
         expect(v1[name]).toBeDefined();
         expect(
            maskUpstreamChannel(withoutV0Alias(v0[name], name), name),
         ).toEqual(maskUpstreamChannel(inV0Words(v1[name], name), name));
      }
      // v1 names the bound table by its tableId where it has one.
      expect(v1.ExtractStatus.properties?.tableId).toBeDefined();
      expect(v1.QueryPathExtract.properties?.tableId).toBeDefined();
   });

   it("v1: a plan entry names its mechanism, and nothing defaults a stored kind", () => {
      const mechanism = v1.BuildPlanEntry.properties?.mechanism;
      expect(mechanism?.enum).toEqual(["stored", "extract"]);
      expect(v1.BuildPlanEntry.required).toContain("mechanism");
      expect(flat(mechanism?.description)).toContain("`ExtractPlan`");
      const text = readFileSync(resolve(REPO_ROOT, "api-doc.v1.yaml"), "utf8");
      expect(text).not.toMatch(/PersistedSourceKind|default: persist/);
   });

   for (const [name, schemas] of [
      ["v0", v0],
      ["v1", v1],
   ] as const) {
      const table = name === "v0" ? "physicalTableName" : "tableName";
      const destination = name === "v0" ? "destination" : "destinationName";
      const tableId = name === "v1" ? ["tableId"] : [];
      const entry = name === "v0" ? "PersistSourcePlan" : "BuildPlanEntry";

      it(`${name}: no extract component, nor anything else, is marked in development`, () => {
         for (const component of SHARED) {
            expect(schemas[component].description ?? "").not.toMatch(
               IN_DEVELOPMENT,
            );
         }
         const text = readFileSync(
            resolve(
               REPO_ROOT,
               name === "v0" ? "api-doc.yaml" : "api-doc.v1.yaml",
            ),
            "utf8",
         );
         expect(text).not.toMatch(IN_DEVELOPMENT);
      });

      it(`${name}: the plan entry carries extract and neverLive, both optional`, () => {
         const plan = schemas[entry];
         expect(plan.properties?.extract?.$ref).toBe(ref("ExtractPlan"));
         expect(plan.required ?? []).not.toContain("extract");
         for (const schema of [entry, "RefusedSource"]) {
            const field = schemas[schema].properties?.neverLive;
            expect(field?.type).toBe("boolean");
            expect(schemas[schema].required ?? []).not.toContain("neverLive");
            expect(field?.description).toContain("Absent means false");
         }
         const extract = schemas.ExtractPlan;
         expect(keys(extract)).toEqual(
            sorted([
               "target",
               "address",
               ...TARGET_FORM,
               "modelPath",
               "generatedFrom",
               "exactCompare",
            ]),
         );
         expect(sorted(extract.required ?? [])).toEqual(
            sorted(["target", "address", "modelPath"]),
         );
         // Any query-shaped target; running it answers from the copy.
         expect(flat(extract.description)).toContain(
            "a query-shaped target annotated `#(extract) into=` (a named query, a view, or a query-shaped source)",
         );
         expect(flat(extract.description)).toContain(
            "Running the target answers from its stored copy, never live.",
         );
         expect(extract.properties?.address?.pattern).toBe(ADDRESS);
         // A fallback on #(extract) is refused; an inherited one is ignored.
         expect(extract.description).toContain(
            "a `freshness.fallback=` written on `#(extract)` is refused (`extract-unknown-key`",
         );
         expect(extract.description).toContain(
            "one in the package default is ignored",
         );
         // freshness.max sits on the plan entry, beside its window, not in
         // extract: the declaration alone decides it, for every kind, and no
         // manifest changes it (decided 2026-12-13).
         const max =
            name === "v0"
               ? plan.properties?.freshnessMaxSeconds
               : schemas.Freshness.properties?.maxSeconds;
         expect(max?.type).toBe("integer");
         expect(flat(max?.description)).toContain(
            "The declaration alone decides it",
         );
         if (name === "v1") {
            const entryFreshness = propertyOf(
               schemas.ManifestEntry,
               "freshness",
            );
            expect(entryFreshness?.$ref).toBe(ref("Freshness"));
            expect(flat(entryFreshness?.description)).toContain(
               "It never carries `maxSeconds`",
            );
         } else {
            // A host sends no max, and the window and fallback it sent
            // before 0.25.0 are ignored.
            expect(
               propertyOf(schemas.ManifestEntry, "freshnessMaxSeconds"),
            ).toBeUndefined();
            for (const field of [
               "freshnessWindowSeconds",
               "freshnessFallback",
            ]) {
               const prop = propertyOf(schemas.ManifestEntry, field);
               expect(prop?.deprecated).toBe(true);
               expect(flat(prop?.description)).toContain("Ignored");
               // Any value is accepted, so a generated client may send what
               // a control plane stored: no type, format or enum.
               expect([field, prop?.type, prop?.format, prop?.enum]).toEqual([
                  field,
                  undefined,
                  undefined,
                  undefined,
               ]);
            }
         }
         expect(plan.required ?? []).not.toContain("freshnessMaxSeconds");
         if (name === "v1") {
            expect(plan.properties?.freshness?.$ref).toBe(ref("Freshness"));
            expect(plan.properties?.freshnessMaxSeconds).toBeUndefined();
         }
      });

      it(`${name}: a refused extract carries its finding and the extract refusal reason`, () => {
         const refused = schemas.RefusedSource;
         expect(refused.properties?.extractFinding?.$ref).toBe(
            ref("ExtractFinding"),
         );
         const reasons =
            name === "v0"
               ? refused.properties?.reason?.enum
               : schemas.RefusalReason.enum;
         expect(reasons).toContain(
            name === "v0" ? "extract_finding" : "EXTRACT_FINDING",
         );
      });

      it(`${name}: an extract's build instruction carries the generation the host chose`, () => {
         const field = schemas.BuildInstruction.properties?.extract;
         expect(field?.$ref).toBe(ref("ExtractInstruction"));
         expect(schemas.BuildInstruction.required ?? []).not.toContain(
            "extract",
         );
         const instruction = schemas.ExtractInstruction;
         // v1 names the choice as a plan entry does, `refresh`.
         const mode = name === "v0" ? "mode" : "refresh";
         // The generation is the instruction's own (D-A). v0 keeps
         // `extract.generation` as its deprecated alias for one release; v1
         // has no alias at all.
         expect(keys(instruction)).toEqual(
            sorted([
               ...(name === "v0" ? ["generation"] : []),
               mode,
               "base",
               ...(name === "v0" ? ["upstreams"] : []),
            ]),
         );
         expect(instruction.properties?.[mode]?.enum).toEqual([
            "full",
            "incremental",
         ]);
         // v0 echoes the starting state whole on the instruction: the base's
         // entry, each upstream's. v1 names the base generation only, and the
         // build reads both from the copy's serving entries.
         if (name === "v0") {
            expect(instruction.properties?.base?.required).toEqual([
               "generation",
               "entry",
            ]);
            expect(instruction.properties?.base?.properties?.entry?.$ref).toBe(
               ref("ManifestEntry"),
            );
            expect(instruction.properties?.upstreams?.items?.$ref).toBe(
               ref("ManifestEntry"),
            );
         } else {
            expect(instruction.properties?.base?.required).toEqual([
               "generation",
            ]);
            expect(flat(instruction.description)).toContain(
               "the serving entries are a build's one upstream channel",
            );
         }
         expect(flat(instruction.description)).toContain(
            "a build is refused when generation N is already recorded, as a table or a snapshot",
         );
         expect(instruction.required).toBeUndefined();
         const top = schemas.BuildInstruction.properties?.generation;
         expect(top?.type).toBe("integer");
         expect(top?.minimum).toBe(1);
         if (name === "v0") {
            expect(instruction.properties?.generation?.deprecated).toBe(true);
            expect(flat(top?.description)).toContain(
               "`extract.generation` is read as a deprecated alias of this field: deprecated in 0.26.0, refusal (400) planned for 0.28.0.",
            );
         } else {
            expect(instruction.properties?.generation).toBeUndefined();
            expect(flat(top?.description)).toContain(
               "It is the only place v1 names the generation: `ExtractInstruction` carries none.",
            );
            expect(flat(top?.description)).not.toContain("extract.generation");
         }
         expect(instruction.description).toContain(
            "`<address>__g<generation>`",
         );
         expect(instruction.description).toContain(`\`${table}\``);
         // auto mode never wedges on a generation written but not recorded.
         expect(instruction.description).toContain("whichever is highest");
      });

      it(`${name}: a manifest entry carries what the build reports and the host echoes`, () => {
         const field = propertyOf(schemas.ManifestEntry, "extract");
         expect(field?.$ref).toBe(ref("ExtractManifestFields"));
         const fields = schemas.ExtractManifestFields;
         expect(keys(fields)).toEqual(
            sorted([
               "target",
               "address",
               ...(name === "v0" ? ["generation"] : []),
               "snapshot",
               "base",
               "watermark",
               "markRule",
               "upstreams",
            ]),
         );
         // Each upstream is one of two kinds, told apart by `kind`.
         const items = fields.properties?.upstreams?.items as Schema & {
            oneOf?: Schema[];
            discriminator?: {
               propertyName?: string;
               mapping?: Record<string, string>;
            };
         };
         expect(items.discriminator).toEqual({
            propertyName: "kind",
            mapping: {
               extract: ref("ExtractUpstreamGeneration"),
               stored: ref("ExtractUpstreamStoredTable"),
            },
         });
         expect(items.oneOf?.map((o) => o.$ref)).toEqual([
            ref("ExtractUpstreamGeneration"),
            ref("ExtractUpstreamStoredTable"),
         ]);
         expect(
            sorted(schemas.ExtractUpstreamGeneration.required ?? []),
         ).toEqual(
            sorted([
               "kind",
               "target",
               "generation",
               // v1 names a build by its identity, address and generation.
               ...(name === "v1" ? ["address"] : []),
            ]),
         );
         expect(
            sorted(schemas.ExtractUpstreamStoredTable.required ?? []),
         ).toEqual(
            sorted([
               "kind",
               "sourceEntityId",
               "physicalTableName",
               // v1 names a build by its identity, address and generation.
               ...(name === "v1" ? ["builtAddress", "generation"] : []),
            ]),
         );
         // The build read is named by its generation; builtAt is
         // provenance, naming it only for an entry written before 0.28.0.
         if (name === "v0") {
            expect(
               flat(
                  schemas.ExtractUpstreamStoredTable.properties?.generation
                     ?.description,
               ),
            ).toContain(
               "an echoed entry without one is accepted through 0.28.x",
            );
         }
         expect(fields.properties?.base?.required).toEqual(["generation"]);
         expect(flat(fields.properties?.base?.description)).toContain(
            "Present exactly on an incremental generation.",
         );
         // An incremental generation's table is its chain's full generation's.
         expect(flat(fields.description)).toContain(
            "`<address>__g<generation>` for a full generation, and for an incremental one its base's table, `<address>__g<k>`, k the full generation that began its chain",
         );
         expect(flat(fields.description)).toContain(
            "an entry with no `snapshot`, a full generation's name that is not `<address>__g<generation>`, an incremental generation's (one with `base`) that is not `<address>__g<k>` for a k no greater than `base.generation`",
         );
         expect(flat(fields.properties?.watermark?.description)).toContain(
            "a host echoes it unchanged and never parses it",
         );
         // An incremental generation shares its base's table; expiry spares bound snapshots.
         expect(flat(fields.description)).toContain(
            "any generation on that table included: an incremental generation shares its base's table",
         );
         expect(flat(fields.description)).toContain(
            "A server spares every tagged snapshot except those of generations it dropped itself (`auto` mode's version reclaim and its superseded-generation reclaim, below). In orchestrated mode the host expires the rest under the rule it applies to table drops: it spares the snapshots stored or bound manifests name and the `snapshot` every serving replica's `/status` reports, and expires an explicit list of the address's other snapshots, never everything older than a cut-off",
         );
         // Every generation, a full one included, carries its snapshot. Its
         // generation is the entry's own (D-A); `extract.generation` is its
         // deprecated mirror, written for one release.
         expect(sorted(fields.required ?? [])).toEqual(
            sorted(["target", "address", "snapshot"]),
         );
         const entryGeneration = propertyOf(
            schemas.ManifestEntry,
            "generation",
         );
         expect(entryGeneration?.type).toBe("integer");
         if (name === "v0") {
            expect(fields.properties?.generation?.deprecated).toBe(true);
            expect(flat(entryGeneration?.description)).toContain(
               "it reads this field first, and an entry whose two values differ is refused",
            );
         } else {
            // v1 has no `extract.generation`: the entry's own is the one.
            expect(fields.properties?.generation).toBeUndefined();
            // and it is required on every v1 entry, stored or extract.
            expect(
               propertyOf(schemas.ManifestEntry, "generation"),
            ).toBeDefined();
            expect(
               schemas.ManifestEntry.allOf?.flatMap((s) => s.required ?? []),
            ).toContain("generation");
            expect(flat(entryGeneration?.description)).not.toContain(
               "extract.generation",
            );
         }
         expect(fields.properties?.address?.pattern).toBe(ADDRESS);
         expect(fields.description).toContain("`dataAsOf`");
         expect(fields.description).toContain("no `neverLive`");
         expect(fields.description).toContain("may drop");
         // dataAsOf travels with extract, and an extract entry without it binds nothing.
         expect(fields.description).toContain("required on an extract's entry");
         expect(fields.description).toContain("no `dataAsOf`");
         expect(
            propertyOf(schemas.ManifestEntry, "dataAsOf")?.readOnly,
         ).not.toBe(true);
      });

      it(`${name}: the collation-order notice is a package load warning line`, () => {
         const text = schemas.ExtractFindingCode.description ?? "";
         expect(text).toContain("[extract-collation-order] <message>: <why>");
         expect(text).toContain("`Package.warnings`");
         expect(text).toContain("`VersionStatus.warnings`");
         // A warn-severity warning, never an ExtractFinding: the code is not an ExtractFindingCode.
         expect(text.replace(/\s+/g, " ")).toContain(
            "reaches the wire only as a package load warning of severity `warn`",
         );
         expect(schemas.ExtractFindingCode.enum).not.toContain(
            "extract-collation-order",
         );
         expect(text).not.toContain("`info`");
         // The surfaces the notice rides carry a warn severity.
         if (name === "v0") {
            expect(schemas.PackageWarning.properties?.severity?.enum).toEqual([
               "error",
               "warn",
            ]);
         } else {
            expect(schemas.Severity.enum).toContain("warn");
         }
      });

      it(`${name}: /status lists this replica's extracts per version`, () => {
         if (name === "v0") {
            const field = schemas.PackageStatusEntryFields.properties?.extracts;
            expect(field?.type).toBe("array");
            expect(field?.items?.$ref).toBe(ref("ExtractStatus"));
         } else {
            // v1: one verdict list for every kind, each extract's row
            // carrying its ExtractStatus (materialization-architecture
            // divergence 7); no list of extracts beside it.
            expect(schemas.VersionStatus.properties?.extracts).toBeUndefined();
            const field = schemas.VersionStatus.properties?.serveVerdicts;
            expect(field?.type).toBe("array");
            expect(field?.items?.$ref).toBe(ref("ServeVerdict"));
            const verdict = schemas.ServeVerdict;
            for (const key of [
               "address",
               "target",
               "generation",
               "manifestGeneration",
               "physicalTableName",
               "state",
               "problem",
               "kind",
            ]) {
               expect(verdict.properties?.[key]).toBeDefined();
            }
            expect(verdict.properties?.extract?.$ref).toBe(
               ref("ExtractStatus"),
            );
         }
         const status = schemas.ExtractStatus;
         expect(keys(status)).toEqual(
            sorted([
               "target",
               ...TARGET_FORM,
               "modelPath",
               "address",
               "state",
               table,
               destination,
               ...tableId,
               "generation",
               "dataAsOf",
               "snapshot",
               "manifestGeneration",
               "freshnessMaxSeconds",
               "expiresAt",
               "finding",
               "findings",
               "problem",
            ]),
         );
         expect(status.properties?.state?.enum).toEqual([
            "bound",
            "awaiting_build",
            "refused",
            "expired",
            "catalog_unreadable",
         ]);
         expect(sorted(status.required ?? [])).toEqual(
            sorted(["address", "modelPath", "state", "target"]),
         );
         expect(status.description).toContain("THIS server");
         expect(status.description).toContain("aggregates");
      });

      it(`${name}: findings, fixes and edits have their pinned shapes`, () => {
         expect(keys(schemas.ExtractFinding)).toEqual(
            sorted([
               "code",
               "detail",
               "severity",
               "location",
               "message",
               "why",
               "fix",
               "into",
            ]),
         );
         expect(
            keys(schemas.ExtractFinding.properties?.location ?? {}),
         ).toEqual(sorted(["file", "line", ...TARGET_FORM, "column"]));
         expect(
            schemas.ExtractFinding.properties?.location?.properties?.line
               ?.description,
         ).toContain("0-based");
         // Structured lines are 0-based; rendered <file>:<line>: text is 1-based.
         expect(
            schemas.ExtractFinding.properties?.location?.properties?.line?.description?.replace(
               /\s+/g,
               " ",
            ),
         ).toContain(
            "Structured line fields are 0-based (LSP, as in Malloy, `/compile`, `compile_model` and v1 `Range`); rendered `<file>:<line>:` text is 1-based.",
         );
         // Every ExtractFinding is a refusal.
         expect(schemas.ExtractFinding.properties?.severity?.enum).toEqual([
            "error",
         ]);
         expect(keys(schemas.ExtractFix)).toEqual(
            sorted(["requiresConfirmation", "note", "edits"]),
         );
         // A fix makes at least one edit; advice alone is fix: [] with the advice in why or message.
         expect(schemas.ExtractFix.properties?.edits?.minItems).toBe(1);
         expect(schemas.ExtractFix.description).toContain("`fix: []`");
         expect(schemas.ExtractFix.description).toContain(
            "a refusal with an empty `fix` rejects a publish",
         );
         expect(keys(schemas.ExtractEdit)).toEqual(
            sorted(["kind", ...TARGET_FORM, "column", "expression", "value"]),
         );
         expect(schemas.ExtractEdit.properties?.kind?.enum).toEqual([
            "set_query_column",
            "set_column_compare",
         ]);
         // set_column_compare carries one value, exact, and always asks.
         // Kinds and values are open sets: ignore a fix with an edit you do not know.
         expect(schemas.ExtractEdit.properties?.value?.enum).toBeUndefined();
         expect(flat(schemas.ExtractEdit.description)).toContain(
            "a client ignores a fix with an edit it does not know",
         );
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-file-outside-package",
         );
         expect(
            (schemas.ExtractEdit.description ?? "").replace(/\s+/g, " "),
         ).toContain("Always `requiresConfirmation`");
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-caller-dependent",
         );
         // Only refusals are ExtractFindings; declaration codes are load lines.
         expect(schemas.ExtractFindingCode.enum).not.toContain(
            "extract-not-query",
         );
         expect(schemas.ExtractFindingCode.description).toContain("1-based");
      });

      it(`${name}: the path report has an extract kind naming each extract read`, () => {
         expect(schemas.QueryPathTableKind.enum).toContain("extract");
         const field = schemas.QueryPathServer.properties?.extracts;
         expect(field?.items?.$ref).toBe(ref("QueryPathExtract"));
         expect(sorted(schemas.QueryPathExtract.required ?? [])).toEqual(
            sorted(["target", table, "generation", "snapshot", "dataAsOf"]),
         );
      });

      it(`${name}: an extract's refusal body carries ExtractUnavailableDetails`, () => {
         // Since 0.25.0 a reader an extract cannot answer gets SOURCE_REFUSED;
         // 0.26.0 removed detail.legacyReason (v1 details.legacyReason). The
         // two refinement refusals keep their own reasons (400s).
         const reasons = [
            "SOURCE_REFUSED",
            "EXTRACT_REFINEMENT_REFUSED",
            "EXTRACT_TIMEZONE_REFUSED",
         ];
         if (name === "v1") {
            for (const gone of ["EXTRACT_AWAITING_BUILD", "EXTRACT_REFUSED"]) {
               expect(schemas.ErrorReason.enum).not.toContain(gone);
            }
         } else {
            expect(schemas.Error.properties).not.toHaveProperty("detail");
         }
         if (name === "v0") {
            expect(schemas.Error.properties?.extract?.$ref).toBe(
               ref("ExtractUnavailableDetails"),
            );
            for (const reason of reasons) {
               expect(schemas.Error.properties?.reason?.description).toContain(
                  reason,
               );
            }
         } else {
            for (const reason of reasons) {
               expect(schemas.ErrorReason.enum).toContain(reason);
            }
            expect(schemas.Error.properties?.details?.description).toContain(
               "`ExtractUnavailableDetails`",
            );
         }
         // An extract past its freshness bound answers SOURCE_REFUSED with
         // `load-table-expired`: EXTRACT_EXPIRED is retired (0.25.0).
         if (name === "v0") {
            expect(
               (schemas.Error.properties?.reason?.description ?? "").includes(
                  "* EXTRACT_EXPIRED:",
               ),
            ).toBe(false);
         } else {
            expect(schemas.ErrorReason.enum).not.toContain("EXTRACT_EXPIRED");
         }
         const details = schemas.ExtractUnavailableDetails;
         expect(keys(details)).toEqual(
            sorted([
               "target",
               ...TARGET_FORM,
               "modelPath",
               "findingCode",
               "field",
            ]),
         );
         expect(sorted(details.required ?? [])).toEqual(
            sorted(["modelPath", "target"]),
         );
         expect(details.description).toContain("not retried");
         // A refinement the copy cannot answer is a 400, not a 409, never retried.
         expect(flat(details.description)).toContain(
            "nor are `EXTRACT_REFINEMENT_REFUSED` and `EXTRACT_TIMEZONE_REFUSED` (each a 400, not a 409)",
         );
         expect(flat(details.description)).toContain(
            "or a 400 with `EXTRACT_REFINEMENT_REFUSED`",
         );
         expect(flat(details.description)).toContain(
            '"a refinement of it cannot be answered from its stored copy"',
         );
         expect(flat(details.description)).toContain(
            "`<what>` is `query <queryName>`, `view <sourceName>.<viewName>` or `source <sourceName>`",
         );
         expect(JSON.stringify(schemas)).not.toContain(
            "EXTRACT_QUERY_NOT_RUNNABLE",
         );
         if (name === "v0") {
            const responses = parse(
               readFileSync(resolve(REPO_ROOT, "api-doc.yaml"), "utf8"),
            ).components.responses as Record<string, { description: string }>;
            expect(responses.BadRequest.description).toContain(
               "EXTRACT_REFINEMENT_REFUSED",
            );
            const conflicts = Object.values(responses)
               .map((r) => r.description)
               .filter((d) => d.includes("EXTRACT_AWAITING_BUILD"));
            expect(conflicts.length).toBeGreaterThan(0);
            for (const text of conflicts) {
               expect(text).not.toContain("EXTRACT_REFINEMENT_REFUSED");
            }
         }
      });
   }

   it("no spec or doc names the deleted EXTRACT_SQL_REFUSED", () => {
      for (const file of ["api-doc.yaml", "api-doc.v1.yaml"]) {
         expect(readFileSync(resolve(REPO_ROOT, file), "utf8")).not.toContain(
            "EXTRACT_SQL_REFUSED",
         );
      }
      expect(v1.ErrorReason.enum).not.toContain("EXTRACT_SQL_REFUSED");
      expect(docs).not.toContain("EXTRACT_SQL_REFUSED");
   });

   it("package-scoped raw-SQL routes read what the connection reads; introspection of a target refuses with a 400", () => {
      type Op = {
         operationId?: string;
         description?: string;
         responses?: Record<string, { description?: string; $ref?: string }>;
      };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const find = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const flat = (text: string | undefined) =>
         (text ?? "").replace(/\s+/g, " ");

      // Raw SQL at package scope answers as at environment scope.
      for (const id of [
         "post-sqlsource-in-package",
         "post-querydata-in-package",
         "post-temporarytable-in-package",
      ]) {
         const op = find("api-doc.yaml", id);
         const text = flat(op?.description);
         expect(text).toContain(
            "Publisher hides none of its own tables, stored or extracts.",
         );
         expect(text).not.toContain("EXTRACT_SQL_REFUSED");
         expect(op?.responses?.["409"]).toBeUndefined();
      }
      // A declared target is not a table at package scope.
      for (const id of ["get-table-in-package", "get-table-stats-in-package"]) {
         expect(flat(find("api-doc.yaml", id)?.description)).toContain(
            "400 `reason` EXTRACT_TARGET_REFUSED (`extract-target-introspection`)",
         );
      }
      expect(
         flat(find("api-doc.yaml", "list-tables-in-package")?.description),
      ).toContain("This listing leaves it out");

      // v1's version routes reach only the duckdb sandbox, which binds no extract.
      const v1Op = find("api-doc.v1.yaml", "run-sql-in-version");
      expect(v1Op?.responses?.["409"]).toBeUndefined();
      expect(flat(v1Op?.responses?.["400"]?.description)).toContain(
         "No extract reason: a version's connections are its `duckdb` sandbox, which binds no extract.",
      );
   });

   it("EXTRACT_TARGET_REFUSED is defined alike in both specs", () => {
      const flat = (text: string | undefined) =>
         (text ?? "").replace(/\s+/g, " ");
      const v0Responses = parse(
         readFileSync(resolve(REPO_ROOT, "api-doc.yaml"), "utf8"),
      ).components.responses as Record<string, { description: string }>;
      for (const text of [
         flat(v0Responses.BadRequest.description),
         flat(v0.Error.properties?.reason?.description),
         flat(v1.ErrorReason.description),
      ]) {
         expect(text).toContain("EXTRACT_TARGET_REFUSED");
      }
      expect(v1.ErrorReason.enum).toContain("EXTRACT_TARGET_REFUSED");
      expect(flat(v0Responses.BadRequest.description)).toContain(
         "`search_database_schema`",
      );
      expect(
         docs.split("\n").some((l) => l.startsWith("| `extract-raw-sql`")),
      ).toBe(false);
      expect(flat(docs)).toContain(
         "The package-scoped raw-SQL routes (`sqlQuery`, `sqlSource`, `sqlTemporaryTable`) answer as the environment-scoped ones do",
      );
      expect(flat(docs)).toContain(
         "a read of its columns, collations or stats answers 400 `EXTRACT_TARGET_REFUSED` (`extract-target-introspection`",
      );
   });

   it("docs/extracts.md names only what this release leaves out, never a phase's debt", () => {
      expect(docs).not.toContain("### What the implementations still owe");
      expect(docs).toContain("### Not in this release");
      // Every connection type with a describer is an origin; none is listed
      // as waiting for one.
      expect(flat(docs)).not.toContain("has no describer");
      expect(flat(docs)).not.toContain("is pending");
      expect(flat(docs)).toContain(
         "is built over that stored table, never from the origin's raw rows",
      );
   });

   it("the host's questions: empty bind, activation gate, one address, dataAsOf, reclaim", () => {
      // C5: what Publisher drops itself; everything else is the host's.
      const GC =
         "Publisher drops an extract's tables only (a) a failed build's tables it created itself, (b) in `auto` mode, an auto run's tables once their version is archived or deleted and no other run and no stored or bound manifest names them, and (c) in `auto` mode, the generations a newer run superseded (the retention rule below); it then expires the snapshots of the generations it dropped.";
      const GC_HOST =
         "Every other generation, including one a host instructed and never bound, is the host's to drop, under the rule above. In v1, drop it with `drop-table`, which refuses `TABLE_IN_USE` while a run, a loaded copy, or a registered version's manifest (loaded or not) still names it. In v0, drop it with `drop-storage-materialized-table`";
      const GC_INTERIM =
         "a v0 host applies the rule above itself (no stored manifest bound to a loaded version names the generation, and no serving replica reports it), then drops it through the admin API's catalog route";
      const flat = (text: string | undefined) =>
         (text ?? "").replace(/\s+/g, " ");
      for (const schemas of [v0, v1]) {
         const fields = flat(schemas.ExtractManifestFields.description);
         // C1: an empty manifest is a valid bind that unbinds.
         expect(fields).toContain(
            schemas === v0
               ? 'A manifest with no entries (v0 `{"entries": {}}`, v1 an external manifest `[]`) is a valid bind'
               : 'A manifest with no entries (v0 `{"entries": {}}`, v1 `Version.serving.entries: []`) is a valid bind',
         );
         // C3: one address per target; two entries for one target bind neither.
         expect(fields).toContain("so it plans one `address` per target");
         expect(fields).toContain("Publisher never picks one");
         // C4: dataAsOf is an instant.
         expect(fields).toContain(
            "`dataAsOf` is read as an instant (RFC 3339, compared by time to the millisecond), never byte for byte",
         );
         // C5: Publisher reclaims only what its runs record.
         expect(fields).toContain(GC);
         expect(fields).toContain(GC_HOST);
         expect(fields).toContain(GC_INTERIM);
         expect(fields).not.toContain("a deleted run's");
         // drop-materialized-table is database-tier only; it never reaches an extract.
         expect(fields).not.toContain("drop-materialized-table");
         // C2: v0's gate needs the digest, since the URI is not enough; v1's
         // reads the applied serving generation, since entries travel inline.
         const status = flat(schemas.ExtractStatus.description);
         if (schemas === v0) {
            expect(status).toContain(
               "AND the version's bound-manifest digest (v0 `boundManifestDigest`, v1 `manifestBinding.digest`) equals the sha256 of the bytes the host wrote",
            );
            expect(status).toContain("The bound URI alone is not sufficient");
         } else {
            expect(status).toContain(
               "AND the version's applied serving generation (`VersionStatus.serving.servingGeneration`) equals the one the host bound. The host hashes nothing",
            );
         }
      }
      for (const phrase of [
         "**An empty manifest**",
         "**One address per target.**",
         "**`dataAsOf` is an instant.**",
         GC,
         GC_HOST,
         GC_INTERIM,
         "The bound URI alone is not sufficient",
      ]) {
         expect(flat(docs)).toContain(phrase);
      }
   });

   it("v1 query-model lists the extract reasons it answers, by status", () => {
      const doc = parse(
         readFileSync(resolve(REPO_ROOT, "api-doc.v1.yaml"), "utf8"),
      ) as {
         paths: Record<
            string,
            Record<
               string,
               {
                  operationId?: string;
                  responses?: Record<string, { description?: string }>;
               }
            >
         >;
      };
      const op = Object.values(doc.paths)
         .flatMap((item) => Object.values(item))
         .find((o) => o?.operationId === "query-model");
      const badRequest = op?.responses?.["400"]?.description ?? "";
      const conflict = op?.responses?.["409"]?.description ?? "";
      expect(badRequest).not.toContain("EXTRACT_SQL_REFUSED");
      for (const reason of ["EXTRACT_REFINEMENT_REFUSED"]) {
         expect(badRequest).toContain(`\`${reason}\``);
         expect(conflict).not.toContain(reason);
      }
      // An extract that cannot answer is SOURCE_REFUSED, told apart by its
      // finding; since 0.26.0 the 0.24.x reasons are not named beside it.
      expect(conflict).toContain("`SOURCE_REFUSED`");
      for (const code of [
         "load-table-unbuilt",
         "extract-*",
         "load-table-expired",
      ]) {
         expect(conflict).toContain(`\`${code}\``);
      }
      for (const reason of [
         "EXTRACT_AWAITING_BUILD",
         "EXTRACT_REFUSED",
         "EXTRACT_EXPIRED",
         "legacyReason",
      ]) {
         expect(conflict).not.toContain(reason);
         expect(badRequest).not.toContain(reason);
      }
   });

   it("v1: an external manifest may carry an extract entry's dataAsOf and extract", () => {
      const text = v1.ManifestEntry.description ?? "";
      expect(text).toContain("`callerTableId`, `dataAsOf` and `extract`");
      expect(text).toContain("must carry `dataAsOf`");
      // A non-extract entry's supplied dataAsOf is read as its age anchor, as v0 reads it.
      expect(propertyOf(v1.ManifestEntry, "dataAsOf")?.description).toContain(
         "as the table's age anchor",
      );
   });

   it("docs/extracts.md states the target collision rule and both numeric notes", () => {
      expect(docs).toContain("`minItems: 1`");
      expect(docs).toContain("carries `fix: []`");
      // An unmapped member under an array has no edit: fix: [], advice in why.
      expect(docs).toContain(
         "no edit can cast a member inside an array: cast it in the origin's SQL (<cast>), or leave <column> out of the query",
      );
      expect(docs).toContain("none (`fix: []`) for a member under an array");
   });

   it("docs/extracts.md: MotherDuck is refused as an unsupported origin", () => {
      const line = (begin: string) =>
         docs.split("\n").find((l) => l.startsWith(begin)) ?? "";
      expect(line("| MotherDuck |")).toBe(
         "| MotherDuck | unsupported (see `extract-origin-unsupported`) |",
      );
      expect(line("| `extract-origin-unsupported`")).toContain(
         "MotherDuck cannot be an extract origin yet: Publisher cannot tell which organization its token reaches",
      );
      expect(line("| `extract-connection-identity-incomplete`")).not.toContain(
         "MotherDuck",
      );
   });

   it("docs/extracts.md: neverLive is set on every extract's entry, derived from its refuse fallback", () => {
      expect(flat(docs)).toContain(
         "It is derived from the entry's resolved `freshness.fallback`, never from its kind: every extract's entry carries it, since an extract resolves to `refuse`",
      );
      expect(flat(docs)).not.toContain("`neverLive` is first emitted once");
   });

   it("docs/extracts.md: any query-shaped target, run from its copy, refinements bounded", () => {
      const d = flat(docs);
      expect(docs).toContain("## Targets, and running them");
      expect(docs).not.toContain("EXTRACT_QUERY_NOT_RUNNABLE");
      expect(docs).not.toContain("| `extract-query-referenced`");
      for (const phrase of [
         "`#(extract)` annotates a query-shaped target, and nothing else (`extract-not-query`): an extract copies an explicit column list, so nothing is copied by accident.",
         "Running the target answers from its stored copy, never live",
         "a `where:` on an output that is not a plain projection of a same-named source field",
         "a nest of a view target (`s -> { nest: v }`), or the view called on an extension of `s`",
         "`<file>:<line>: [extract-refinement-filters-output] <view or query> uses <construct>: a refinement of it filters the stored output, not <source>'s rows, so it can answer differently from live.`",
         "`view: w is v + { … }` and `view: w is { nest: v }` are views on `s` that would run `v` live, and fail the load. Both are `extract-refined`.",
         "An extract may read another extract of its own package",
         "so the stored-source refusal (`extract_reader_stored`) does not apply to it",
         "a call of an extract's target included, reports `servedBy.kind: extract`",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(
         flat(
            docs.split("\n").find((l) => l.startsWith("| `extract-not-query`")),
         ),
      ).toContain("never a table-shaped source");
   });

   it("docs/extracts.md carries phase 1's wording for its codes", () => {
      const row = (code: string) =>
         docs.split("\n").find((l) => l.startsWith(`| \`${code}\``)) ?? "";
      // SQL on the bound connection is held to a scope, never refused for being there.
      expect(row("extract-raw-sql")).toBe("");
      // K-5: model text reads only its own package's extracts.
      expect(flat(docs)).toContain(
         "Model text cannot read another package's extracts.",
      );
      expect(flat(docs)).toContain(
         "is refused, with the code `extract-read-out-of-scope`",
      );
      // The boundary is a managed connection's; any other route to a
      // destination's catalog is the operator's to keep from packages.
      expect(flat(docs)).toContain(
         "This boundary holds on a managed connection and on the connection a package extracts into",
      );
      expect(flat(docs)).toContain(
         "build into a `destinationSchema` of its own, never `main`",
      );
      expect(row("extract-origin-unsupported")).toContain(
         "`<conn>.sql(…), a managed destination catalog`",
      );
      const unqualified = row("extract-table-unqualified");
      for (const part of [
         "`schema` on Postgres",
         "`project` on BigQuery",
         "`database and schema` on Snowflake and SQL Server (where `dbo` is never assumed)",
         "`database` on MySQL",
         "`catalog and schema` on Trino and Databricks",
      ]) {
         expect(unqualified).toContain(part);
      }
      const identity = row("extract-connection-identity-incomplete");
      for (const part of [
         "`catalog.postgresConnection`",
         "`a configuration (it does not resolve)`",
      ]) {
         expect(identity).toContain(part);
      }
      expect(row("extract-destination-unconfigured")).toContain(
         "`<declared>: no storage destination builds extracts for <name>: configure one over its catalog whose destinationSchema is not main or a schema <name> reads`",
      );
      expect(docs).toContain("Targets compare case-insensitively");
      expect(docs).toContain(
         "rounds to 9 decimal places at the origin; pick the scale the values need",
      );
      expect(docs).toContain(
         "keeps the column's scale; a sum past 38 digits cannot be held",
      );
      expect(docs).toContain("[extract-collation-order] <message>");
      expect(docs.replace(/\s+/g, " ")).toContain(
         "with severity `warn`: a `Package.warnings` entry in v0 (`PackageWarning.severity` `warn`, its file in `model`), a `VersionStatus.warnings` problem in v1 (`Problem.severity` `warn`, its file in `modelPath`)",
      );
      expect(docs).not.toContain("severity `info`");
      expect(docs.replace(/\s+/g, " ")).toContain(
         "**Line numbers.** Structured line fields are 0-based (LSP, as in Malloy, `/compile`, `compile_model` and v1 `Range`)",
      );
   });

   it("the notice's why travels in its message, and phase 1 emits it", () => {
      const flat = docs.replace(/\s+/g, " ");
      expect(flat).toContain(
         "`<file>:<line>: [extract-collation-order] <message>: <why>`",
      );
      expect(flat).toContain(
         "A warning has no `why` field, so the emitter appends it to the message: `<message>: <why>`",
      );
      expect(flat).not.toContain(
         "`extract-collation-order` as a package load warning line of severity `warn` rather than",
      );
   });

   it("an extract's freshness window is optional and inherited; its max is tag-only", () => {
      const flat = (text: string | undefined) =>
         (text ?? "").replace(/\s+/g, " ");
      expect(docs).not.toContain("extract-freshness-window-missing` |");
      expect(flat(docs)).toContain(
         "an extract with no window anywhere is never late",
      );
      expect(flat(docs)).toContain(
         "read from the tag only: never inherited from the model file or the package",
      );
      expect(flat(docs)).toContain(
         "checked against its own tag's window (against the package default window it fails the load from 0.28.0, as `freshness-max-below-window`, below; it warned on 0.26.x and 0.27.x)",
      );
      for (const schemas of [v0, v1]) {
         const text = flat(schemas.ExtractPlan.description);
         expect(text).toContain(
            "resolved as a stored table's is (the tag's `freshness.window=`, else the package's; a model file's `## freshness` is not read since 0.26.0), and absent when neither sets one",
         );
         expect(text).toContain("read from the tag only and never inherited");
      }
   });

   it("compare= replaces bytewise=, and an extract query is caller-independent", () => {
      const flat = (text: string | undefined) =>
         (text ?? "").replace(/\s+/g, " ");
      // `bytewise` as a describe's comparison kind is a different word.
      const all = [docs, ...[v0, v1].map((x) => JSON.stringify(x))];
      for (const text of all) {
         expect(text).not.toContain("bytewise=");
         expect(text).not.toContain("add_bytewise");
      }
      const d = flat(docs);
      // Written before the field it applies to, never before a statement.
      expect(d).toContain('#(column) compare="exact" name }');
      expect(d).not.toContain('#(column) compare="exact" select:');
      expect(d).toContain(
         "| `exact` | the only value read today: case-, accent- and padding-sensitive, in codepoint order |",
      );
      for (const reserved of [
         "| `origin` | reserved",
         "`nocase`, `noaccent`, `pad`, composed with dots (`nocase.noaccent`) | reserved",
         "| `icu.<locale>` | reserved |",
      ]) {
         expect(d).toContain(reserved);
      }
      expect(d).toContain(
         "The check is the same on every field a package writes, an extract's output or not",
      );
      expect(d).toContain(
         'On a field that is not an extract\'s output, a valid `compare="exact"` loads and does nothing.',
      );
      expect(d).not.toContain("is not read yet and fails nothing");
      expect(d).toContain(
         "`an extract is built for no caller, and has no live answer to fall back to`",
      );
      expect(d).toContain(
         "an extract copies an explicit column list, so nothing is copied by accident",
      );
      for (const schemas of [v0, v1]) {
         expect(flat(schemas.ExtractPlan.description)).toContain(
            "an extract copies an explicit column list, so nothing is copied by accident",
         );
      }
   });

   it("a retired storage= declaration is rewritten into a generated extract", () => {
      for (const schemas of [v0, v1]) {
         const gen = schemas.ExtractPlan.properties?.generatedFrom;
         expect(gen?.type).toBe("object");
         expect(sorted(gen?.required ?? [])).toEqual(
            sorted(["modelPath", "annotation"]),
         );
         expect(gen?.properties?.annotation?.enum).toEqual([
            "materialize",
            "persist",
         ]);
         expect(keys(gen ?? {})).toEqual(
            sorted(["modelPath", "annotation", ...TARGET_FORM]),
         );
         expect(schemas.ExtractPlan.required ?? []).not.toContain(
            "generatedFrom",
         );
         expect(flat(gen?.description)).toContain(
            "fails the package's load instead of being refused alone, so it is never a `refusedSources` entry.",
         );
         expect(flat(gen?.description)).not.toContain("empty-`fix`");
      }
      const d = flat(docs);
      for (const phrase of [
         "## Rewritten `storage=` declarations",
         "`<file>__<target>__<4 hex of the model path>`, or `name=`'s leaf",
         '`compare="exact"` on every column that compares case-insensitively at the origin, or whose comparison cannot be read',
         "the connection's default project on a BigQuery table that names none (refused when the connection names none)",
         "a cast on an unconstrained numeric, at the widest scale read",
         '`` <file>:<line>: [storage-rewritten] <source>: `storage="<dest>"` is retired: write `#(extract) into="<managed>.<target>" …`. It is served as that extract now, so it never answers live and answers only once its extract is built; on a host that does not build extracts yet it will not answer. This will fail the load in a future release. ``',
         "**In a future release `storage=` will fail the load**",
         "A declaration the rewrite cannot convert for what its text says **fails the whole package's load**",
         "A hand-written `#(extract)` follows the same outcome rule for the findings both can raise",
         "A finding the origin's state raises refuses that extract alone, never the package's load: its readers answer 409 `SOURCE_REFUSED` (its own `extract-*` finding), `/status` reports it `refused` with its `finding`, and the rest of the package loads and serves.",
         "the extract stays `bound` and keeps serving that generation, with a package warning naming the finding. What its next build does depends on the finding. One its load's column prediction makes (from Malloy's own result types, or its incremental settings: `extract-type-unmapped`, `extract-watermark-unsupported`) marks it refused in the build plan, so no build is attempted: a standalone run skips it, and a host's run whose instructions name it is refused when created (400 `build_instructions_invalid`). Any other leaves its build to run, and one whose origin still cannot be reached or described fails.",
         "Under a host's run, whose manifest keeps naming that generation, neither changes what serves. A standalone run of every source that does not build it (it skips it, or its build fails) writes a manifest with no entry for the extract, so once that manifest binds it has no generation bound (a run that wrote no entry at all and failed a build fails instead, and the manifest bound before stays): it is refused (409 `SOURCE_REFUSED` (its own `extract-*` finding)) while a load still finds the finding, and awaits its build (409 `SOURCE_REFUSED` (`load-table-unbuilt`)) once a reload no longer does. A standalone run of named sources carries forward the entry of each extract it does not build, so the extract keeps serving that generation (until its `freshness.max=`, if any, passes) unless the run attempts to build it and that build fails. Findings from the text alone always fail the load.",
         "A rollup (`#(rollup)`) over a rewritten base is refused alone (`rollup-not-built`, reason `extract_reader_stored`, naming both fixes: drop the rollup, or drop `storage=` from the base)",
         "drops `storage=`, with a warning, and becomes a database-tier rollup in the base's warehouse",
         "each rewritten declaration answers 409 `SOURCE_REFUSED` (`load-table-unbuilt`) until its first generation binds. There is no pre-build.",
         "`<dest> has no managed DuckLake connection over its catalog: add one`",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("origins, identity and phase 1's settled wording", () => {
      for (const schemas of [v0, v1]) {
         const plan = schemas.ExtractPlan.properties ?? {};
         expect(flat(plan.target?.description)).toContain(
            "Each part matches `^[A-Za-z_][A-Za-z0-9_]*$`",
         );
         expect(flat(plan.address?.description)).toContain(
            "for a `.sql()` origin, its SQL text and its connection's identity; for a `publisher` proxy, the remote's configured base URL plus the remote environment and connection names, as written in the proxy's connection config, read with no network call at load",
         );
         expect(flat(schemas.ExtractManifestFields.description)).toContain(
            "a `dataAsOf` that is not an ISO 8601 timestamp with a date, a time and a zone, or one more than five minutes ahead of the server's clock",
         );
         expect(
            flat(
               schemas.ExtractFinding.properties?.location?.properties?.line
                  ?.description,
            ),
         ).toContain(
            "the target's declaration (the query, view or source, not its `#(extract)` annotation)",
         );
      }
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      for (const phrase of [
         "An extract reads from Postgres, BigQuery, Snowflake, DuckDB, SQL Server, MySQL, Databricks, Trino, a `publisher` proxy",
         "DuckLake is an origin only for a chained extract",
         "a file read by a path inside the package root, by that package-relative path and the size and sha256 of each file it matches, read once per package load (immutable within a version, so cached per version; an unversioned package's edited file is read again at its next reload, which watch mode runs on a save, and a build that reads a file edited since the load writes nothing and fails, asking for a reload, since its table's address names the file as the load read it); a file read by URL (a `file://` URL stays refused as an absolute path) as a warehouse table is by its name",
         "the ETag a build reads is recorded on the build as provenance, never in the address",
         "| `publisher` proxy | the remote's configured base URL, plus the remote environment and connection names, as written in the proxy's connection config (the parts of its `connectionUri`; its `accessToken` never). Read from the config alone, with no network call at load |",
         "for a `.sql()` origin, hand-written or generated, its SQL text and the connection's identity",
         "An extract query is built for no caller, which is stricter than a stored table's build",
         "A joined source's gate counts, at any depth.",
         "not its `#(extract)` annotation's",
         "a `dataAsOf` that is not an ISO 8601 timestamp with a date, a time and a zone, or one more than five minutes ahead of the server's clock",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(row("| `extract-into-invalid`")).toContain(
         "each a letter or underscore followed by letters, digits and underscores",
      );
      expect(row("| `extract-table-unqualified`")).toContain(
         "a path that escapes the root, or an absolute local path, is `extract-file-outside-package`",
      );
      expect(row("| `extract-table-unqualified`")).not.toContain(
         "must be a URL or an absolute path",
      );
      expect(row("| `extract-origin-unsupported`")).toContain(
         "(Postgres, BigQuery, Snowflake, DuckDB, SQL Server, MySQL, Databricks, Trino, a `publisher` proxy and, for a chained extract, DuckLake are origins)",
      );
   });

   it("incremental extracts: snapshot generations on the wire", () => {
      for (const schemas of [v0, v1]) {
         expect(schemas.QueryPathExtract.properties?.snapshot?.type).toBe(
            "integer",
         );
         expect(schemas.QueryPathExtract.required ?? []).toContain("snapshot");
         expect(flat(schemas.ExtractInstruction.description)).toContain(
            `its table name is the base's, the table of ${schemas === v0 ? "`base.entry`" : "the base generation's entry"}, \`<address>__g<k>\` where k is the full generation that began the chain (never \`__g<base.generation>\` when the base is itself incremental), and it takes the next generation number`,
         );
      }
      const d = flat(docs);
      for (const phrase of [
         "### Incremental extracts",
         "Readers read `<table> AT (VERSION => <snapshot>)`",
         "`extract.snapshot` (required on every generation)",
         "and expires an explicit list of the address's other snapshots, never everything older than a cut-off",
         "which takes into=, freshness.window=, freshness.max=, refresh=, watermark=, merge_key=, lookback= and query_metadata.<name>=",
         "an incremental build's instruction carries the base generation's entry in `extract.base.entry`",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("Kyle's answers: origin state, qualifiers, the time-zone 400, the snapshot read", () => {
      for (const schemas of [v0, v1]) {
         const status = schemas.ExtractStatus;
         const state = flat(status.properties?.state?.description);
         expect(state).toContain(
            "`refused`: a finding from the origin's state (`extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported` and `extract-watermark-unsupported`) when this version loaded (`finding`), with no generation bound, or `extract-upstream-refused`.",
         );
         expect(state).toContain(
            "With a generation bound at its current address in the manifest bound at (re)load, an extract carrying a finding from the origin's state stays `bound` and keeps serving that generation, with `finding` set and a package warning naming it. Its next build is not attempted when the finding is its load's column prediction's (the build plan marks it refused), and fails when its origin still cannot be reached or described. Under a host's run, whose manifest keeps naming that generation, neither changes what serves; a standalone run of every source that does not build it (it skips it, or its build fails) writes no entry for it, so once that manifest binds it is `refused` while a load still finds the finding, while a standalone run of named sources carries its entry forward unless the run attempts to build it (a build of it that fails drops the entry too). Such an extract is a `refusedSources` entry only when its column prediction refused it, since the build plan then never builds it.",
         );
         expect(flat(status.properties?.finding?.description)).toContain(
            "and on a `bound` extract kept serving past a finding from the origin's state",
         );
         // The alias rule for the snapshot read lives in the docs, not on the wire.
         expect(flat(status.properties?.snapshot?.description)).not.toContain(
            "does not parse",
         );
         expect(flat(schemas.ExtractPlan.description)).toContain(
            "The query is built for no caller, which is stricter than a stored table's build",
         );
         expect(flat(schemas.ExtractPlan.description)).not.toContain(
            "caller-independent, as a stored table's build is",
         );
         expect(
            flat(
               schemas.ExtractUnavailableDetails.properties?.field?.description,
            ),
         ).toContain("With `EXTRACT_TIMEZONE_REFUSED`");
      }
      const v0Responses = parse(
         readFileSync(resolve(REPO_ROOT, "api-doc.yaml"), "utf8"),
      ).components.responses as Record<string, { description: string }>;
      expect(v0Responses.BadRequest.description).toContain(
         "EXTRACT_TIMEZONE_REFUSED",
      );
      expect(v1.ErrorReason.enum).toContain("EXTRACT_TIMEZONE_REFUSED");
      const d = flat(docs);
      for (const phrase of [
         "Every finding is decided at load, the same way on a standalone server (whose bound generations are its own run store's) and a host (whose are its manifest's), for a hand-written extract and a generated one alike",
         "| the origin's state: `extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported` | that extract alone is refused: its readers fail `SOURCE_REFUSED` (its own `extract-*` finding), `/status` reports it `refused` with its `finding`, and the rest of the package serves |",
         "Every code is in exactly one row: none is decided by default.",
         "A hand-written extract names every part itself. A rewritten `storage=` declaration fills only a BigQuery table's missing project",
         "fails 400 `EXTRACT_TIMEZONE_REFUSED`, its message and `extract.field` naming the field",
         // The conservative reading: no stored truncation is carried to read time.
         "None is carried to read time, so every such read is refused, even where the timestamp itself is stored beside it; a stored timestamp read as itself is not.",
         "a truncation or an extraction of a timestamp (`d is ts.day`, `hour(ts)`, aggregated or not, a date's excepted)",
         "(`<table> AS a AT (VERSION => <snapshot>)`), or the read is wrapped in a subquery, since `<table> AT (…) AS a` does not parse",
         "There is no pre-build.",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("the adversarial check's fixes", () => {
      for (const schemas of [v0, v1]) {
         const details = flat(schemas.ExtractUnavailableDetails.description);
         expect(details).toContain(
            '"a timezone: query reads a stored truncation its copy holds in the build\'s zone"',
         );
         expect(details).toContain(
            "names the target as the model writes it and the target's declaration (a query, a view or a source)",
         );
         expect(details).not.toContain(
            "as the model writes it and the target,",
         );
      }
      expect(flat(v1.StoredKind.description)).toContain(
         "so `persist` also marks a query-shaped-source extract",
      );
      const v0Plan = v0.PersistSourcePlan.properties?.origin?.description;
      expect(flat(v0Plan)).toContain(
         "so `persist` also marks a query-shaped-source extract",
      );
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      for (const phrase of [
         'a column given an inferred `compare="exact"` (a deny-list term fails open over it) that an access gate or a `where:` reads',
         "`<q>` is the target, rendered `q` for a named query, `s.v` for a view, and `s` for a query-shaped source",
         "A held extract is a `refusedSources` entry only when its column prediction refused it, since the build plan then never builds it.",
         "| `extract.base.generation` | exactly on an incremental generation |",
         "Generations are write-once: a build is refused when generation N is already recorded, as a table or a snapshot",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(row("| `extract-file-outside-package`")).toContain(
         "an extract's table name hashes a file by its path in the package and its content",
      );
   });

   it("an incremental or chained build's echoed starting state is checked", () => {
      // v1 reads the base and upstream entries from the copy's serving
      // entries; v0 takes them on the instruction.
      const v1Text = flat(v1.ExtractInstruction.description);
      for (const phrase of [
         "the serving entries are a build's one upstream channel",
         "each matched by its build identity, the address and `generation`",
         "A `400` (`INVALID_REQUEST`, its `InvalidRequestDetails` naming the field) answers a `base.generation` for which the copy's serving entries hold no entry at this extract's `extract.address`",
         "A `failures` entry answers what only the catalog can tell: a base snapshot that does not exist on that table, and a head that is not that snapshot.",
         "equals the base entry's `extract.snapshot` (every generation's entry carries one, a full base's the snapshot that created the table)",
      ]) {
         expect(v1Text).toContain(phrase);
      }
      for (const schemas of [v0, v1]) {
         const text = flat(schemas.ExtractInstruction.description);
         for (const phrase of [
            "An incremental build always extends the table's head",
            "So the next build after a rollback to an older generation is a full reseed. Two builds of one address never both commit.",
            "A chained extract, or one over a stored table, never extends its base: an incremental instruction for it builds a full generation of the same number instead (`<address>__g<generation>`, its entry with no `base`), and the run logs why (reason `chained`)",
            "starts from the boundary the base generation recorded in its snapshot's tag, the newest watermark its copy held at or below a cap on that build's clock for a date or timestamp",
            "never from the echoed `watermark`, which is informational",
         ]) {
            expect(text).toContain(phrase);
         }
      }
      {
         const schemas = v0;
         const text = flat(schemas.ExtractInstruction.description);
         for (const phrase of [
            "(v0 the whole entry; v1 the external-manifest form, read-only fields left out)",
            "so they are a second way to pass upstreams, for extracts only",
            "inside the commit's transaction the build checks that the base table's latest snapshot equals `base.entry.extract.snapshot` (every generation's entry carries one, a full base's the snapshot that created the table)",
            `A \`400\` (v0 \`reason\` \`BUILD_INSTRUCTIONS_INVALID\`; v1 \`INVALID_REQUEST\`, its \`InvalidRequestDetails\` naming the field) answers: \`base.entry\` whose ${schemas === v0 ? "generation (`generation`, or its deprecated alias `extract.generation`)" : "`generation`"} is not \`base.generation\`, whose \`extract.address\` or \`extract.target\` is not this version's plan's`,
            "an `upstreams` entry whose `extract.target` is not one this extract reads, whose `extract.address` is not that upstream's plan address in this version",
            "A `failures` entry answers what only the catalog can tell: a `base.entry` snapshot that does not exist on that table, and a head that is not that snapshot.",
         ]) {
            expect(text).toContain(phrase);
         }
      }
      for (const schemas of [v0, v1]) {
         expect(
            flat(
               schemas.ExtractManifestFields.properties?.watermark?.description,
            ),
         ).toContain("Informational");
         expect(JSON.stringify(schemas.ExtractInstruction)).not.toContain(
            "echoed whole",
         );
      }
      const d = flat(docs);
      expect(d).toContain(
         "An incremental build always extends the table's head.",
      );
      expect(d).toContain(
         "the echoed `watermark` is informational and never read",
      );
      expect(d).not.toContain("a URL, by ETag");
      expect(d).not.toContain("only the first commits");
      expect(d).toContain(
         'declared `refresh="incremental"` builds a new full generation every time, never a delta',
      );
      expect(d).toContain(
         "A 400 (v0 `reason` `BUILD_INSTRUCTIONS_INVALID`; v1 `INVALID_REQUEST`, its `InvalidRequestDetails` naming the field)",
      );
      // An extract upstream on the manifest entry is {kind, target, generation},
      // and on v1 also the `address` its generations are counted under.
      for (const schemas of [v0, v1]) {
         expect(keys(schemas.ExtractUpstreamGeneration)).toEqual(
            sorted([
               "kind",
               "target",
               "generation",
               ...(schemas === v1 ? ["address"] : []),
            ]),
         );
      }
   });

   it("the origin streams' additions", () => {
      const origin =
         "`extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported` and `extract-watermark-unsupported`";
      for (const schemas of [v0, v1]) {
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-collation-unsupported",
         );
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-precision-lost",
         );
         expect(
            flat(schemas.ExtractStatus.properties?.state?.description),
         ).toContain(origin);
      }
      const d = flat(docs);
      expect(d).toContain(
         "| the origin's state: `extract-origin-unreachable`, `extract-origin-incompatible`, `extract-type-unmapped`, `extract-numeric-unconstrained`, `extract-collation-unacknowledged`, `extract-collation-unsupported`, `extract-watermark-unsupported` | that extract alone is refused",
      );
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      expect(row("| `extract-collation-unsupported`")).toContain(
         "(Snowflake's `-pi`)",
      );
      expect(row("| `extract-collation-unsupported`")).toContain(
         "none (`fix: []`)",
      );
      expect(row("| `extract-precision-lost`")).toContain(
         "`an extract must hold every value exactly, and its timestamps hold microseconds`",
      );
      // A build failure, never a load finding.
      expect(row("| `extract-precision-lost`")).toContain(
         "A build failure, never a load finding: the build fails, reported as its `SourceFailure` (v0 `code` `extract_finding` with this message as `reason`; v1 `reason` `EXTRACT_FINDING` with it as `message`), with the finding as `extractFinding`.",
      );
      expect(row("| `extract-precision-lost`")).toContain(
         "once the run commits the extract stops serving its previous generation and awaits a build (409 `SOURCE_REFUSED` (`load-table-unbuilt`))",
      );
      for (const schemas of [v0, v1]) {
         expect(
            flat(schemas.ExtractStatus.properties?.state?.description),
         ).not.toContain("extract-precision-lost");
         expect(flat(schemas.ExtractFindingCode.description)).toContain(
            "Five codes are a build's failure, never decided at load: `extract-precision-lost`, `extract-merge-key-not-unique`, `extract-merge-key-null`, `extract-generation-unconfirmed` and `extract-build-conflict`. Each fails one build, as its `SourceFailure` (v0 `code` `extract_finding`, v1 `reason` `EXTRACT_FINDING`) with the finding as `extractFinding`",
         );
         const failure = propertyOf(schemas.SourceFailure, "extractFinding");
         expect(failure?.$ref).toBe(ref("ExtractFinding"));
      }
      expect(propertyOf(v1.SourceFailure, "reason")?.enum).toContain(
         "EXTRACT_FINDING",
      );
      const v0Code = flat(propertyOf(v0.SourceFailure, "code")?.description);
      expect(v0Code).toContain(
         "`table_ownership_unverified` (who holds it could not be read), or `contract_capture_failed`",
      );
      expect(v0Code).toContain(
         "`extract_finding` (an extract's build failed; `extractFinding` carries the finding",
      );
      expect(v0Code).toContain(
         "not `retryable`: a rebuild fails the same way until the origin's data or the model changes",
      );
      expect(v0Code.indexOf("`extract_finding`")).toBeGreaterThan(
         v0Code.indexOf("`instruction_unresolved`"),
      );
      const v1Reason = flat(
         propertyOf(v1.SourceFailure, "reason")?.description,
      );
      expect(v1Reason).toContain(
         "Present when the source was refused, or failed for a reason a client may branch on: the eligibility check's codes, `MANAGED_BUILD_DESTINATION_AMBIGUOUS` among them, and `EXTRACT_FINDING` for an extract's build failure.",
      );
      expect(v1Reason).toContain(
         "a client treats a reason it does not know as a generic build failure",
      );
      for (const phrase of [
         "a column that compares punctuation-insensitively (`extract-collation-unsupported`), which no inferred `compare=` can acknowledge",
         "a hand-written extract over such a column, and a rewritten declaration, is refused alone (`extract-collation-unsupported`)",
         "That covers an unmappable column; a column that compares punctuation-insensitively (`extract-collation-unsupported`)",
      ]) {
         expect(d).toContain(phrase);
      }
      for (const phrase of [
         "Snowflake `TIMESTAMP_LTZ` is stored as a UTC `TIMESTAMP`, so its Malloy type stays `timestamp`.",
         "**Collations are never kept.** DuckLake stores no collation",
         "a DuckDB column collated `NOCASE` or `NOACCENT` included",
         "v0 `POST /environments/{environment}/connections/{connection}/extractDescribe` (environment-scoped only",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(d).not.toContain("keep their collation");
   });

   it("the proxy describe route (#2218's shape)", () => {
      type Op = {
         operationId?: string;
         requestBody?: { content?: Record<string, { schema?: Schema }> };
         responses?: Record<
            string,
            { $ref?: string; content?: Record<string, { schema?: Schema }> }
         >;
      };
      const pathsOf = (file: string) =>
         (
            parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
               paths: Record<string, Record<string, Op>>;
            }
         ).paths;
      const v0Op =
         pathsOf("api-doc.yaml")[
            "/environments/{environmentName}/connections/{connectionName}/extractDescribe"
         ]?.post;
      const v1Op =
         pathsOf("api-doc.v1.yaml")[
            "/environments/{environmentName}/connections/{connectionName}:describe-extract"
         ]?.post;
      for (const [op, statuses] of [
         [v0Op, ["200", "400", "401", "404", "424", "500", "503"]],
         [v1Op, ["200", "400", "404", "413", "424", "429", "500", "503"]],
      ] as const) {
         expect(sorted(Object.keys(op?.responses ?? {}))).toEqual(
            sorted([...statuses]),
         );
         expect(
            op?.requestBody?.content?.["application/json"]?.schema?.$ref,
         ).toBe(ref("ExtractDescribeRequest"));
         expect(
            op?.responses?.["200"]?.content?.["application/json"]?.schema?.$ref,
         ).toBe(ref("ExtractDescription"));
      }
      for (const schemas of [v0, v1]) {
         const req = schemas.ExtractDescribeRequest;
         expect(sorted(req.required ?? [])).toEqual(sorted(["sql", "columns"]));
         expect(keys(req)).toEqual(
            sorted([
               "sql",
               "columns",
               "target",
               "file",
               "exactCompare",
               "timeoutMs",
            ]),
         );
         expect(
            (req.properties?.sql as Schema & { maxLength?: number })?.maxLength,
         ).toBe(1000000);
         expect(
            (req.properties?.columns as Schema & { maxItems?: number })
               ?.maxItems,
         ).toBe(10000);
         expect(keys(req.properties?.target ?? {})).toEqual(
            sorted(TARGET_FORM),
         );
         expect(flat(req.properties?.timeoutMs?.description)).toContain(
            "capped at 120000",
         );
         expect(keys(schemas.ExtractDescribeColumn)).toEqual(
            sorted(["name", "code", "projection", "aggregate", "calculation"]),
         );
         expect(flat(schemas.ExtractColumnRef.description)).toContain(
            "Only `kind` `table` with a name-only `tablePath` is used; any other reference is dropped, and the column reads as unknown.",
         );
         const desc = schemas.ExtractDescription;
         expect(sorted(desc.required ?? [])).toEqual(
            sorted(["columns", "findings", "notices"]),
         );
         expect(flat(desc.description)).toContain(
            "is the `extract-origin-unreachable` finding inside a 200",
         );
         const strings =
            schemas.ExtractDescribedColumn.properties?.strings?.items;
         expect(sorted(strings?.required ?? [])).toEqual(
            sorted(["path", "comparison", "acknowledged"]),
         );
         expect(
            flat(
               strings?.properties?.comparison?.properties?.kind?.description,
            ),
         ).toContain("An open set");
         expect(keys(schemas.ExtractNotice)).toEqual(
            sorted(["code", "message", "why", ...TARGET_FORM, "path"]),
         );
      }
      const d = flat(docs);
      for (const phrase of [
         "v1 `POST /environments/{environment}/connections/{connection}:describe-extract`",
         "plus the legacy `/projects/{project}/connections/{connection}/extractDescribe`",
         "A 404 means the remote predates extracts; that, any other non-2xx but the `EXTRACT_DESCRIBE_ORIGIN_REFUSED` 400, and a timeout are `extract-origin-unreachable` locally.",
         "`<conn> could not describe <q>: <path> matches no file`",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(d).not.toContain("pending #2218's shape");
      // SQL, files and relay: one wording, in both specs and the docs.
      const sqlRule =
         "On every dialect the route describes exactly one SELECT and executes nothing of the caller's text; the database itself enforces a single statement (on SQL Server, nothing executes) and describes the query without executing it: Postgres by extended-protocol Parse/Describe in a READ ONLY transaction; MySQL with `multipleStatements: false` and prepared-statement metadata; Snowflake with `MULTI_STATEMENT_COUNT=1` and the driver's describe-only mode; SQL Server by `sp_describe_first_result_set`, which executes nothing: the batch is only analyzed, so no statement in it runs, and the route accepts only a batch whose first result set it describes, refusing one the procedure reports an error for. On SQL Server the describe's guarantee is that nothing executes, not a single-statement check: the caller's text is never executed, and the build runs Publisher's own compiled statement separately; BigQuery by one query job, described by `dryRun`, and refused unless the dry run's `statistics.query.statementType` is `SELECT` (a `SCRIPT`, DML or DDL is refused); Trino by a prepared statement and `DESCRIBE OUTPUT`; Databricks by one statement per request and `DESCRIBE QUERY`. It runs in a read-only session or transaction wherever the dialect offers one. The caller's SQL is never wrapped in DDL and never placed in a multi-statement batch; a subquery wrap inside one statement the database has verified as single is allowed.";
      // A DuckDB-family connection is refused before anything binds (#2218).
      const fileRule =
         "A DuckDB, DuckLake or MotherDuck connection is refused with a 400 before anything binds, `reason` `EXTRACT_DESCRIBE_ORIGIN_REFUSED`";
      const duckdbWhy =
         "DuckDB reads a file at bind time to learn its columns, so a describe could return what a file holds";
      const noColumns =
         "A describe whose request carries no columns fails closed as `extract-origin-unreachable` too";
      const relayRule =
         "It overwrites every relayed finding's and notice's `location` and target form with the values it sent, relays `message` and `why` as text only, and accepts a `duckdbType` only when it is a type Publisher maps.";
      const failClosed =
         "or any malformed field makes the whole describe `extract-origin-unreachable`, failing closed";
      const v0Desc = flat(
         (v0Op as { description?: string } | undefined)?.description,
      );
      const v1Desc = flat(
         (v1Op as { description?: string } | undefined)?.description,
      );
      for (const text of [v0Desc, v1Desc, d]) {
         for (const rule of [
            sqlRule,
            relayRule,
            failClosed,
            duckdbWhy,
            noColumns,
         ]) {
            expect(text).toContain(rule);
         }
         expect(text).not.toContain("as `sqlSource` checks it");
         expect(text).not.toContain("as `run-sql` checks it");
      }
      for (const schemas of [v0, v1]) {
         expect(flat(schemas.ExtractDescribeRequest.description)).toContain(
            sqlRule,
         );
      }
      // Snowflake integers, and the collation example by axis.
      expect(d).toContain(
         "`NUMBER(p,0)` maps to `BIGINT` for every `p` up to 38, so its Malloy type stays `bigint` and a query on the copy answers exactly, as live does. A build that meets a value outside the signed 64-bit range fails with `extract-precision-lost`",
      );
      const collation = flat(
         docs
            .split("\n")
            .find((l) => l.startsWith("| `extract-collation-unacknowledged`")),
      );
      expect(collation).toContain("so <equal> may hold there");
      expect(collation).toContain(
         "case `'Acme' = 'ACME'` (`'Acme' != 'ACME'`), accent `'é' = 'e'` (`'é' != 'e'`), trim or padding `'a' = 'a '` (`'a' != 'a '`)",
      );
      expect(collation).not.toContain("so 'Acme' = 'ACME' may hold there");
      expect(docs).not.toContain("T-SQL statement check");
      expect(docs).not.toContain("enforces the single statement");
      expect(flat(docs)).not.toContain(
         "the route accepts exactly one SELECT statement",
      );
      // The refusal, its reason in both specs, and the follow-up owed.
      for (const text of [v0Desc, v1Desc]) {
         expect(text).toContain(fileRule);
         expect(text).not.toContain("lockdown");
         expect(text).not.toContain("a disallowed path answers 400");
      }
      expect(d).toContain(
         "The route refuses a DuckDB, DuckLake or MotherDuck connection with a 400 before anything binds, `reason` `EXTRACT_DESCRIBE_ORIGIN_REFUSED`",
      );
      expect(d).toContain("A local DuckDB or DuckLake origin is unchanged.");
      expect(d).toContain(
         "`'<connection>' is a <dialect> connection, which can read files when it describes a query: an extract's origin through a publisher proxy is never a DuckDB, DuckLake or MotherDuck connection`",
      );
      expect(d).toContain(
         "that needs a per-describe DuckDB instance that replays the connection's attachments with external access off",
      );
      expect(v1.ErrorReason.enum).toContain("EXTRACT_DESCRIBE_ORIGIN_REFUSED");
      expect(flat(v0.Error.properties?.reason?.description)).toContain(
         "EXTRACT_DESCRIBE_ORIGIN_REFUSED",
      );
      for (const phrase of [
         "| Postgres | extended-protocol Parse/Describe, in a READ ONLY transaction | same |",
         "| Snowflake | `MULTI_STATEMENT_COUNT=1` | the driver's describe-only mode |",
         "**Local DuckDB and DuckLake origins** are described by Publisher's lockdown single-SELECT parse (`assertDuckdbOneSelect`), then `DESCRIBE <sql>` on the environment's shared connection; nothing is prepared.",
         "| SQL Server | `sp_describe_first_result_set`, which executes nothing: the batch is only analyzed, so no statement in it runs. The route accepts only a batch whose first result set it describes, and refuses one the procedure reports an error for. | `sp_describe_first_result_set` |",
         "| BigQuery | one query job, refused unless the dry run's `statistics.query.statementType` is `SELECT` (no `SCRIPT`, DML or DDL) | `dryRun` |",
         "| Trino | `PREPARE` | `DESCRIBE OUTPUT` |",
         "A column that projects a table column reads its collation through the RowDescription's table OID and attribute number, from `pg_attribute.attcollation`. A computed text column's collation cannot be read without executing, so it reads as `unknown`",
         "for URL files a per-connection allowlist (scheme, host and path prefix), with link-local, loopback and private addresses refused after DNS resolution and on every redirect",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("the 2026-12-03 round: retention, snapshots, keys, watermarks, write-once, small items", () => {
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      for (const schemas of [v0, v1]) {
         // 3, 8: two new load refusals.
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-key-not-output",
         );
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-watermark-unsupported",
         );
         // 9, 11: build failures, carried as a build's finding.
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-merge-key-not-unique",
         );
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-merge-key-null",
         );
         expect(schemas.ExtractFindingCode.enum).not.toContain(
            "extract-merge-key-invalid",
         );
         expect(schemas.ExtractFindingCode.enum).toContain(
            "extract-generation-unconfirmed",
         );
         expect(flat(schemas.ExtractFindingCode.description)).toContain(
            "Five codes are a build's failure, never decided at load",
         );
         // 2: every generation is read at its snapshot.
         expect(
            flat(
               schemas.ExtractManifestFields.properties?.snapshot?.description,
            ),
         ).toContain(
            "rolling back to a full generation never reads the deltas committed after it",
         );
         expect(
            flat(schemas.ExtractStatus.properties?.snapshot?.description),
         ).toContain("full or incremental");
         // 10: binding checks the echoed snapshot.
         expect(flat(schemas.ExtractManifestFields.description)).toContain(
            "Binding checks the echoed `snapshot`: it must exist on the entry's table and be tagged with this address and generation",
         );
         // 1, 4: retention and auto-mode expiry.
         expect(flat(schemas.ExtractManifestFields.description)).toContain(
            "In `auto` mode, once a standalone run commits and its package binds it, each extract keeps the generation that run bound and the one before it; an older generation of the same serving line is dropped once no committed run off that line, active run, loaded copy or registered manifest names it, and only once the run that superseded it committed longer ago than the longest a query may run (the larger of `query.maxTimeoutMs`, `query.timeoutMs` and one hour).",
         );
         const instruction = flat(schemas.ExtractInstruction.description);
         // 6: write-once across tables, checked inside the commit.
         expect(instruction).toContain(
            "updates the one row of the address's head table, `<address>__head`",
         );
         // 5, 9: auto mode reseeds; orchestrated fails and the host reseeds.
         expect(instruction).toContain(
            "in `auto` mode Publisher builds a full generation in the same run instead of failing",
         );
         expect(instruction).toContain(
            "every key of the staged delta must be non-null and unique within it",
         );
         // 7: NULL watermarks.
         expect(instruction).toContain(
            "a range replace deletes `<wm> IS NULL OR <wm> >= <start>`",
         );
         // 11: committed but unconfirmed.
         expect(instruction).toContain(
            "A build whose transaction committed but whose snapshot could not be confirmed fails, never retryable",
         );
         // 14: sourceEntityId is the address.
         expect(flat(schemas.ExtractPlan.description)).toContain(
            "The plan entry's `sourceEntityId` is the extract's `address`",
         );
      }
      expect(propertyOf(v1.SourceFailure, "reason")?.enum).toContain(
         "EXTRACT_FINDING",
      );
      const v0Code = flat(propertyOf(v0.SourceFailure, "code")?.description);
      for (const code of [
         "`extract-merge-key-not-unique` and `extract-merge-key-null` (",
         "`extract-generation-unconfirmed` (",
      ]) {
         expect(v0Code).toContain(code);
      }

      // 14: the guarded v0 storage drop is declared, mirroring drop-table.
      type Op = { operationId?: string; description?: string };
      const v0Paths = (
         parse(readFileSync(resolve(REPO_ROOT, "api-doc.yaml"), "utf8")) as {
            paths: Record<string, Record<string, Op>>;
         }
      ).paths;
      const drop =
         v0Paths[
            "/environments/{environmentName}/packages/{packageName}/storageDestinations/{destinationName}/materializedTables/{tableName}"
         ]?.delete;
      expect(drop?.operationId).toBe("drop-storage-materialized-table");
      expect(flat(drop?.description)).toContain(
         "The guarded drop of one table a run of this package built in a storage destination",
      );
      expect(flat(drop?.description)).toContain(
         "through a bound manifest that names an extract generation on it (any generation on that table counts: an incremental generation shares its base's table)",
      );

      // The docs, item by item.
      for (const phrase of [
         // 1, 4
         "**Retention in `auto` mode.** Once a standalone run commits and its package binds it, Publisher keeps, for each extract, the generation that run bound and the one before it",
         "and it then expires the snapshots of the generations it dropped, since a drop alone frees no files. Deltas superseded within a still-loaded version's table are kept.",
         // 2
         "**Every generation is read at its snapshot**, a full one included.",
         "A server spares every tagged snapshot except those of generations it dropped itself (`auto` mode's version reclaim and its superseded-generation reclaim, below). In orchestrated mode the host expires the rest under the rule it applies to table drops: it spares the snapshots stored or bound manifests name and the `snapshot` every serving replica's `/status` reports, and expires an explicit list of the address's other snapshots, never everything older than a cut-off",
         // 5
         "In `auto` mode Publisher reseeds: the run builds a full generation in the same run instead of failing.",
         // 6
         "updates the one row of the address's head table, `<address>__head`",
         // 7
         "**NULL watermarks.** A row whose watermark is NULL is in every delta.",
         "When the base's high-water mark is NULL (every row's watermark is NULL), the delta is the whole origin, a range replace deletes every row first, and the entry carries no `extract.watermark`.",
         // 8
         "A `timestamptz` bound is always written as an explicit UTC instant literal in each dialect's syntax.",
         "its bound rendered from the exact text of the value, never through a JavaScript `Number`",
         "the build pins the origin session's time zone to UTC, and a naive `timestamp` watermark on a dialect whose session zone Publisher cannot pin refuses the extract at load",
         'a string, only when the column is declared `#(column) compare="exact"` and the origin compares it bytewise, so the origin and the copy order it alike',
         // 9
         "every key is non-null and unique within the delta",
         // 10
         "**Binding checks the echoed snapshot.** The entry's `extract.snapshot` must exist on its table **and** be tagged with this address and generation.",
         // 11
         "**Committed but unconfirmed.**",
         // 13
         "Its table is the table of `base.entry`, `<address>__g<k>`, where k is the full generation that began the chain, never `__g<base.generation>` when the base is itself incremental.",
         // 14
         "The plan entry's `sourceEntityId` is the extract's `address`",
         "**Package-file globs.** A file read by a package-relative path may use three glob forms, `*`, `**` and `?`, each matched within the package over the package listing",
      ]) {
         expect(d).toContain(phrase);
      }
      // 3, 8: the refusal rows.
      expect(row("| `extract-key-not-output`")).toContain(
         '`<q>\'s <key>="<column>" is not an output column of <q>',
      );
      expect(row("| `extract-watermark-unsupported`")).toContain(
         "which an incremental extract cannot bound exactly",
      );
      // 9, 11: the build-failure rows.
      expect(row("| `extract-merge-key-not-unique`")).toContain(
         "| build failure |",
      );
      expect(row("| `extract-merge-key-null`")).toContain("| build failure |");
      expect(row("| `extract-merge-key-invalid`")).toContain("| declaration |");
      expect(row("| `extract-generation-unconfirmed`")).toContain(
         "build generation <n+1> next, and never build <n> again",
      );
      // 12: char(n) wording, at #2195's 6a1a5cff.
      const collation = row("| `extract-collation-unacknowledged`");
      for (const phrase of [
         "so 'AB' = 'AB  ' holds there; the stored copy compares exactly, where 'AB' != 'AB  '. Cast <column> to text and declare #(column) compare=\"exact\" on it, the one fix offered, to accept that",
         "the matches the origin made by ignoring trailing spaces, case or accents are lost, so a filter, a grouping, a join or an access gate over it answers differently, and a deny-list gate fails open",
         "No edit can cast a member inside a list or record: cast its values to text in the origin's SQL, or leave <column> out of the query",
      ]) {
         expect(collation).toContain(flat(phrase));
      }
      // 14: extract-unknown-key lists the incremental keys.
      expect(row("| `extract-unknown-key`")).toContain(
         "refresh=, watermark=, merge_key=, lookback=",
      );
      // 15: the proxy's identity is read from its config.
      expect(row("| `publisher` proxy |")).toContain(
         "with no network call at load",
      );
      expect(d).not.toContain("so a local plan's address equals the host's");
   });

   it("the review of the 2026-12-03 round (H1, M1–M7, L1–L7)", () => {
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      type Op = {
         operationId?: string;
         summary?: string;
         description?: string;
         responses?: Record<string, { description?: string }>;
      };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const describeV0 = flat(
         op("api-doc.yaml", "post-extract-describe")?.description,
      );
      const describeV1 = flat(
         op("api-doc.v1.yaml", "describe-extract")?.description,
      );

      // The removed phrasings stay removed.
      for (const text of [
         d,
         JSON.stringify(v0).replace(/\\n|\s+/g, " "),
         JSON.stringify(v1).replace(/\\n|\s+/g, " "),
      ]) {
         for (const gone of [
            "a `snapshot` without `base`",
            "absent on a full one",
            "`s -> v` for a view",
            "must be exactly `<address>__g<generation>`",
            "under the same rule",
            "None of the three is retried",
            "one per-address object",
         ]) {
            expect(text).not.toContain(gone);
         }
      }

      for (const schemas of [v0, v1]) {
         const table = schemas === v0 ? "physicalTableName" : "tableName";
         const instruction = flat(schemas.ExtractInstruction.description);
         const fields = flat(schemas.ExtractManifestFields.description);
         // H1: the table-name rule, full and incremental.
         const baseTable =
            schemas === v0
               ? "`base.entry`'s table"
               : "the base generation's table";
         expect(instruction).toContain(
            `The instruction's \`${table}\` must be \`<address>__g<generation>\` for a full generation, and ${baseTable} (\`<address>__g<k>\`) for an incremental one`,
         );
         expect(
            flat(schemas.ExtractPlan.properties?.address?.description),
         ).toContain(
            schemas === v0
               ? "a full one in the table `<address>__g<generation>`, an incremental one in `base.entry`'s table, `<address>__g<k>`"
               : "a full one in the table `<address>__g<generation>`, an incremental one in its base generation's table, `<address>__g<k>`",
         );
         // M1, M2: expiry spares what manifests and serving replicas name.
         expect(fields).toContain(
            "A server spares every tagged snapshot except those of generations it dropped itself (`auto` mode's version reclaim and its superseded-generation reclaim, below). In orchestrated mode the host expires the rest under the rule it applies to table drops: it spares the snapshots stored or bound manifests name and the `snapshot` every serving replica's `/status` reports, and expires an explicit list of the address's other snapshots, never everything older than a cut-off",
         );
         expect(fields).toContain(
            "Snapshot expiry is split, since a Publisher server cannot see a host's stored manifests or other replicas.",
         );
         // M3: the v0 route's checks, in the GC text.
         expect(fields).toContain(
            "drop it with `drop-storage-materialized-table`, which checks this package's run records, this server's loaded copies and the manifests registered here, and refuses `TABLE_IN_USE` while a run of an unarchived version names the table, a registered version (loaded or not) would serve as its newest run one that names it, a loaded copy here binds it, or the manifest a registered, unarchived version or an unversioned package's `manifestLocation` binds names it (or cannot be read); so archive, delete or rebind a version before dropping its generations. The host still checks the other replicas' `/status` itself, and drops before deleting the last run record that names the table (with none, the route answers 404)",
         );
         // M4: auto numbering reads the tags; after an unconfirmed N, N+1, full.
         expect(instruction).toContain(
            "found in its manifest store, in a listing of the destination schema, or tagged on the address's snapshots in the catalog, whichever is highest, so an unconfirmed generation, or one a crashed run wrote but never recorded, is skipped",
         );
         expect(instruction).toContain(
            "In `auto` mode the run reports that failure and moves on: the next build is generation N+1, and it is full.",
         );
         // M5: an auto reseed reuses N, is a full entry, and is logged.
         expect(instruction).toContain(
            "That reseed takes the same generation number N the incremental never committed; its entry is a full one, with no `base`, and the run logs a line saying the incremental build fell back to a full one, and why. No finding code is reported for it.",
         );
         // M6: the conflict object.
         expect(instruction).toContain(
            "updates the one row of the address's head table, `<address>__head` in the destination schema (`generation`), to its new generation inside its transaction",
         );
         expect(instruction).toContain(
            "The head table is created in its own commit, a racing create's loser carrying on, and garbage collection never drops it.",
         );
         // M7: lookback by type, the zone rule, and the full type list.
         const watermark = flat(
            schemas.ExtractManifestFields.properties?.watermark?.description,
         );
         expect(watermark).toContain(
            'A watermark is a date, a timestamp, a timestamptz, a Malloy `number`, or a string declared `#(column) compare="exact"`',
         );
         expect(watermark).toContain(
            "a `lookback=` that does not fit the type (a duration on a date, timestamp or timestamptz watermark, a number on a `number` one, none on a string) and a naive timestamp watermark on a dialect whose session zone Publisher cannot pin to UTC",
         );
         // L5: the auto note sits with the head check, not the failures list.
         expect(
            instruction
               .trim()
               .endsWith("and a head that is not that snapshot."),
         ).toBe(true);
         expect(instruction).not.toContain(
            "(in `auto` mode, each makes the run build",
         );
         // L6: no watermark when the base's mark is NULL.
         expect(instruction).toContain(
            "the delta is the whole origin and the entry carries no `watermark`",
         );
         expect(watermark).toContain("absent when the base's mark is NULL");
         // L7: the 409 message writes a view as s.v.
         expect(flat(schemas.ExtractUnavailableDetails.description)).toContain(
            "`view <sourceName>.<viewName>`",
         );
      }

      // M3, L4: the v0 route, its checks, its refusals and its run lock.
      const drop = op("api-doc.yaml", "drop-storage-materialized-table");
      const dropText = flat(drop?.description);
      expect(flat(drop?.summary)).not.toContain("storage=");
      expect(dropText).not.toContain("`storage=`");
      for (const phrase of [
         "route checks this package's run records and this server's loaded copies, never another replica's: a host still checks that no serving replica's `/status` reports a generation on the table",
         "under the package's run lock, so no run starts, commits or claims the table between the checks and the drop",
         "Drop the table before deleting the last run record that names it: with none, the route answers 404 `TABLE_NOT_FOUND`.",
         "* 404, with no `reason`: the environment, package, destination or `materializationId` does not exist.",
         "* 404 `TABLE_NOT_FOUND`: no run record of this package records the table in this destination",
         "* 409 `MATERIALIZATION_CONFLICT`: a run of the package is active, or (from 0.26.0) a `name=` build of a table with this name, of any package, is running; the drop is refused at once rather than waiting for that build.",
         "* 409 `TABLE_IN_USE`: a committed run of a loaded (not archived or deleted) version of the package, other than the one `materializationId` names, names the table, so the runs of archived versions in an incremental chain do not block the drop",
         "or a loaded copy on this server of any package in the environment is bound to it",
      ]) {
         expect(dropText).toContain(phrase);
      }
      expect(Object.keys(drop?.responses ?? {}).sort()).toEqual(
         ["204", "400", "404", "409", "410"].sort(),
      );
      expect(
         flat(op("api-doc.yaml", "drop-materialized-table")?.description),
      ).toContain(
         "A table in a storage destination, which this route does not reach, is dropped with `drop-storage-materialized-table`",
      );

      // retryable: false on the two new v0 codes.
      const v0Code = flat(propertyOf(v0.SourceFailure, "code")?.description);
      expect(v0Code).toContain(
         "key, so nothing was written; not `retryable`, and the host reseeds",
      );
      expect(v0Code).toContain(
         "could not be confirmed; not `retryable`, since the generation may exist",
      );
      expect(d).toContain(
         "(`extractFinding.code` `extract-merge-key-not-unique` or `extract-merge-key-null`, v0 `retryable: false`)",
      );
      expect(d).toContain(
         "(`extractFinding.code` `extract-generation-unconfirmed`, v0 `retryable: false`)",
      );

      // L1: the 400 maps to extract-origin-unsupported, and names <dialect>.
      const mapping =
         "Through the proxy, that 400 maps locally to `extract-origin-unsupported`, which is permanent, never to `extract-origin-unreachable`";
      for (const text of [describeV0, describeV1, d]) {
         expect(text).toContain(mapping);
         expect(text).toContain(
            "`'<connection>' is a <dialect> connection, which can read files when it describes a query",
         );
         expect(text).toContain(
            "that, any other non-2xx but the `EXTRACT_DESCRIBE_ORIGIN_REFUSED` 400, and a timeout are `extract-origin-unreachable` locally",
         );
      }
      expect(row("| `extract-origin-unsupported`")).toContain(
         "Through a `publisher` proxy whose remote answers the describe with 400 `EXTRACT_DESCRIBE_ORIGIN_REFUSED`",
      );
      // L3: none of the 400 extract reasons is retried.
      const noRetry =
         "None of these is retried: EXTRACT_REFINEMENT_REFUSED, EXTRACT_TIMEZONE_REFUSED, EXTRACT_TARGET_REFUSED and EXTRACT_DESCRIBE_ORIGIN_REFUSED.";
      expect(flat(v1.ErrorReason.description)).toContain(noRetry);
      expect(flat(v0.Error.properties?.reason?.description)).toContain(noRetry);

      // The docs, item by item.
      for (const phrase of [
         "The instruction's table name must be, for the plan's `address`, `<address>__g<generation>` for a full generation and `base.entry`'s table (`<address>__g<k>`) for an incremental one",
         "DuckLake detects conflicts per table, not per row, so each address has its own table",
         "The head table is created in its own commit; when two creates race, the loser carries on with the table the winner made. Garbage collection never drops it.",
         "In `auto` mode the run reports that failure and moves on: the next build is generation N+1, and it is a full generation.",
         "That reseed takes the same generation number N the incremental never committed; its entry is a full one, with no `base`, and the run logs a line saying the incremental build fell back to a full one, and why",
         "it refuses `TABLE_IN_USE` while a run of a loaded (not archived or deleted) version names the table, so the runs of archived versions in an incremental chain do not block a drop",
         "drops the table before deleting the last run record that names it: with none, the route answers 404 `TABLE_NOT_FOUND`",
         "with `lookback=` a duration",
         "with `lookback=` a number in the column's own units",
         "copy order it alike, with no `lookback=`",
         "`view <source>.<view>` or `source <source>`",
      ]) {
         expect(d).toContain(phrase);
      }
      const wm = row("| `extract-watermark-unsupported`");
      expect(wm).toContain(
         'a watermark is a date, a timestamp, a timestamptz, a number, or a string declared #(column) compare="exact"',
      );
      expect(wm).toContain(
         "a date, timestamp or timestamptz watermark takes a duration, a number one a number, and a string one none",
      );
      expect(wm).toContain(
         "whose session time zone Publisher cannot pin to UTC, so its bound cannot be read exactly",
      );
   });

   it("the proxy client's relay rules (#2218 at 48b9f7c8c)", () => {
      type Op = { operationId?: string; description?: string };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const texts = [
         flat(op("api-doc.yaml", "post-extract-describe")?.description),
         flat(op("api-doc.v1.yaml", "describe-extract")?.description),
         flat(docs),
      ];
      const rules = [
         "These rules bind every implementer of the proxy client, a Credible host included.",
         // 5: no redirect.
         "never follows a redirect, which would send the request, and the token, elsewhere: a redirect fails as `could not connect to the remote`",
         // 4: the byte cap and bounds.
         "It reads the response as it streams and abandons it past 4,000,000 bytes (`the remote answered more than it may`).",
         "Every list in the answer holds at most 10,000 entries, or the answer fails closed, and every string is cut to 4,000 characters.",
         // 1: asked columns only.
         "A described column's name must equal a requested column name.",
         "A finding's `location.column`, a notice's `path` and a string's `path` must equal a requested name or sit under it (`<name>.` or `<name>[`).",
         "An edit's `column` must equal a requested name exactly. A request with no columns admits none.",
         // 2: the closed cast set.
         'A `set_query_column` edit\'s `expression` must be exactly `<head>::"<type>"`.',
         "The head is the requested column's `code`, or its name when it has no code, written as it is when it is a name or a call (`^[A-Za-z_][\\w.]*(\\([^()]*\\))?$`) and as `(<code>)` otherwise; never the output name.",
         "The type is one of `text`, `float8`, `STRING`, `NUMERIC`, `VARCHAR`, `CHAR`, `numeric(p,s)` and `DECIMAL(p,s)`, with 1 ≤ p ≤ 38 and 0 ≤ s ≤ p (and Snowflake's `NUMBER(p,s)` once its describer registers); `CHAR` and `DECIMAL(p,s)` are MySQL's, whose `CAST` takes neither `text` nor `numeric`.",
         "The relay accepts exactly the casts this server's describers write for that finding's family (`castTypes` in `ORIGIN_DESCRIBERS`).",
         // 3: every relayed fix needs confirmation.
         "Every relayed fix is `requiresConfirmation: true`, whatever the remote says",
         // 6: fixed messages, the mapping, detail logged only.
         "followed by one of eight fixed messages: `the proxy names no remote connection`, `could not connect to the remote`, `the remote did not answer within the describe's timeout`, `the remote answered more than it may`, `the remote does not describe extracts (404): it predates extracts`, `the remote refused the extract query (400)`, `the remote answered <status>` and `the remote answered something other than a description`, each `extract-origin-unreachable`.",
         "a 400 whose `reason` is `EXTRACT_DESCRIBE_ORIGIN_REFUSED`, is not one the caller sees",
         "Every other failure maps to `extract-origin-unreachable`.",
         "The detail (the URL, with its userinfo and query dropped, a status, a body excerpt, a driver's text) is logged on the client's server only, never handed on.",
         "`the origin refused the extract query's describe or could not be reached; the remote's log has the detail`",
         "`the origin did not answer within the describe's timeout`; the driver's text goes to the remote's log.",
      ];
      for (const text of texts) {
         for (const rule of rules) {
            expect(text).toContain(flat(rule));
         }
         expect(text).not.toContain("at most 4 MB");
      }
      // 7: a URL's identity drops userinfo and refuses a query or fragment.
      const d = flat(docs);
      expect(d).toContain(
         "an `http` or `https` URL's identity is `new URL(url)` with its username and password cleared, serialized by `toString()`",
      );
      expect(d).not.toContain("by the URL only");
      const unsupported = flat(
         docs
            .split("\n")
            .find((l) => l.startsWith("| `extract-origin-unsupported`")),
      );
      expect(unsupported).toContain(
         "`<q> reads the URL <url> on <conn> with a query string: an extract reads a URL without one, and <conn> carries the credentials`",
      );
      expect(unsupported).toContain(
         "Retrying fails the same; extract from the data's own warehouse, or on the remote itself",
      );
   });

   it("the cast families, relayed notes, table references, URL parsing and the DuckDB budget (#2218 at d46d4a2ee)", () => {
      type Op = { operationId?: string; description?: string };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const d = flat(docs);
      const texts = [
         flat(op("api-doc.yaml", "post-extract-describe")?.description),
         flat(op("api-doc.v1.yaml", "describe-extract")?.description),
         d,
      ];
      for (const text of texts) {
         for (const rule of [
            "Each cast type is in one family: text (`text`, `STRING`, `VARCHAR`, `CHAR`), numeric (`NUMERIC`, `numeric(p,s)`, `DECIMAL(p,s)`, with 1 ≤ p ≤ 38 and 0 ≤ s ≤ p, and Snowflake's `NUMBER(p,s)` once it registers) or float (`float8` only).",
            "`extract-type-unmapped` a text or numeric cast, and `float8` only when the relayed column's `originType` is `real` or `float4`; `extract-numeric-unconstrained` a numeric cast only; `extract-collation-unacknowledged` a text cast only; any other code no `set_query_column` at all.",
            "A cast that does not fit fails the whole describe as `extract-origin-unreachable`.",
            "Every relayed fix's `note` is the client's own, and the remote's note is never shown",
            "`widens to float8: the extract holds the double nearest each value, so 0.1 reads 0.10000000149011612`",
            "`the extract holds the value at the cast's precision and scale: digits past the scale are rounded at the origin, and a value past the precision cannot be held`",
            'A fix that only declares `compare="exact"` gets the client\'s default compare note, `the stored copy compares the column exactly; a filter, a grouping, a join or an access gate over it may answer differently`. Every relayed fix needs confirmation.',
         ]) {
            expect(text).toContain(flat(rule));
         }
      }
      const refs =
         "on Postgres when its parts, folded as Postgres folds them (a plain identifier lower-cased, a quoted one as written), equal a table the SQL's parse reads, folded the same way";
      const bigquery =
         "a two-part path matching only in the connection's resolved project (none while the project is a `{{projectId}}` placeholder)";
      for (const schemas of [v0, v1]) {
         const text = flat(schemas.ExtractColumnRef.description);
         expect(text).toContain(refs);
         expect(text).toContain(bigquery);
         expect(text).toContain("on any other dialect never.");
      }
      expect(d).toContain(refs);
      expect(d).toContain(bigquery);
      expect(d).toContain(
         "A describe past its budget (`timeoutMs`) waits for the statement to finish, with no upper bound, then reports the timeout: it is never interrupted, since the shared connection may be running another caller's statement.",
      );
      expect(
         flat(
            docs
               .split("\n")
               .find((l) => l.startsWith("| `extract-origin-unsupported`")),
         ),
      ).toContain(
         "`<q> reads <path> on <conn>, which does not parse as a URL: an extract reads a URL only in a form it can name`",
      );
      // DECIMAL(p,s) and CHAR are MySQL's casts, the relay rule's only DECIMAL.
      for (const text of texts) {
         expect(text).toContain(
            "`CHAR` and `DECIMAL(p,s)` are MySQL's, whose `CAST` takes neither `text` nor `numeric`",
         );
      }
   });

   it("P3 settlements: snapshot expiry split by who can see what, and number and BigQuery naive watermarks", () => {
      const d = flat(docs);
      const split =
         "Snapshot expiry is split, since a Publisher server cannot see a host's stored manifests or other replicas. A server spares every tagged snapshot except those of generations it dropped itself (`auto` mode's version reclaim and its superseded-generation reclaim, below). In orchestrated mode the host expires the rest under the rule it applies to table drops";
      for (const text of [
         d,
         flat(v0.ExtractManifestFields.description),
         flat(v1.ExtractManifestFields.description),
      ]) {
         expect(text).toContain(split);
         expect(text).not.toContain("does not spare every tagged snapshot");
         expect(text).not.toContain("Snapshot expiry spares exactly");
      }
      for (const schemas of [v0, v1]) {
         const watermark = flat(
            schemas.ExtractManifestFields.properties?.watermark?.description,
         );
         expect(watermark).toContain(
            "a timestamp, a timestamptz, a Malloy `number`, or a string",
         );
         expect(watermark).toContain(
            "On BigQuery a `timestamp` is a `TIMESTAMP`, bound `TIMESTAMP '\u2026+00'`, and a `DATETIME` (`sql native`, rawType `datetime`) is bound `DATETIME '\u2026'`.",
         );
         expect(watermark).not.toContain("integer or");
      }
      for (const phrase of [
         "a Malloy `number` column, its bound rendered from the exact text of the value, never through a JavaScript `Number` (Malloy types Postgres `numeric` and a double alike, so the exact text keeps a decimal exact)",
         "On BigQuery a Malloy `timestamp` is a BigQuery `TIMESTAMP`, its bound `TIMESTAMP '\u2026+00'`, and a `DATETIME`, which arrives as `sql native` with rawType `datetime`, takes a `DATETIME '\u2026'` bound; any other BigQuery type is refused by its type",
         "a Malloy `number` column, its bound rendered from the exact text of the value",
      ]) {
         expect(d).toContain(phrase);
      }
      expect(d).not.toContain("an integer or a decimal");
   });

   it("the final review's fixes (A1, A4–A9, L5)", () => {
      type Op = { operationId?: string; description?: string };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const d = flat(docs);
      const describes = [
         flat(op("api-doc.yaml", "post-extract-describe")?.description),
         flat(op("api-doc.v1.yaml", "describe-extract")?.description),
      ];
      const all = [
         d,
         ...describes,
         JSON.stringify(v0).replace(/\\n|\s+/g, " "),
         JSON.stringify(v1).replace(/\\n|\s+/g, " "),
      ];
      // Superseded texts stay gone.
      for (const text of all) {
         for (const gone of [
            "`prepare()`",
            "keeps the remote's note",
            "A relayed cast fix's `note` is always the client's own",
            "expiry that spares exactly",
            '#2218 writes "a DuckDB connection"',
            "neither hashed nor dropped` For",
            "is a timestamp without a time zone on <conn>, whose BigQuery type",
         ]) {
            expect(text).not.toContain(gone);
         }
      }
      // A1: the local DuckDB describe, and what is owed before the load hook.
      for (const phrase of [
         "Publisher's lockdown single-SELECT parse (`assertDuckdbOneSelect`), then `DESCRIBE <sql>` on the environment's shared connection; nothing is prepared.",
         "waits for the statement to finish, with no upper bound, then reports the timeout",
         // A5
         // A7
         "when the SQL's parse finds a file read (`<file>` shown without its userinfo, query or fragment)",
         // A8
         "so it is neither hashed nor dropped`. For a URL that does not parse,",
         // A9
         "A non-finite value (NaN, `Infinity`, `-Infinity`) is treated like NULL: always in the delta, and never counted toward the high-water mark.",
         "so it is neither hashed nor dropped`. For a URL that does not parse,",
      ]) {
         expect(d).toContain(phrase);
      }
      // A4, L5: which edits relay, and every note the client's own.
      for (const text of [d, ...describes]) {
         for (const rule of [
            "A `set_column_compare` edit is relayed only under `extract-collation-unacknowledged` (`extract-watermark-unsupported` is a load-time check of the annotation, which no describe produces, so it never crosses the proxy), and a cast in the same fix must be a text cast: `text`, `STRING`, `VARCHAR` or `CHAR`.",
            "Every edit's `column` is an asked name and the root of the finding's `location.column`, and a fix holds at most one `set_query_column`.",
            "Every relayed fix's `note` is the client's own, and the remote's note is never shown",
            "The `float8` gate trusts the remote's `originType` (#2218's L5); the client's own note and the forced confirmation cover it.",
         ]) {
            expect(text).toContain(rule);
         }
         expect(text).toContain(
            "(`<file>` shown without its userinfo, query or fragment)",
         );
      }
      // A9 in both specs.
      for (const schemas of [v0, v1]) {
         expect(flat(schemas.ExtractInstruction.description)).toContain(
            "A row whose watermark is NULL, or non-finite (NaN, `Infinity`, `-Infinity`), is in every delta, and a non-finite value never counts toward the high-water mark",
         );
      }
   });

   it("the last texts from #2218 at 9e761c80a: URL identity, the proxy messages, the compare rule, BigQuery watermarks", () => {
      type Op = { operationId?: string; description?: string };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const d = flat(docs);
      const describes = [
         flat(op("api-doc.yaml", "post-extract-describe")?.description),
         flat(op("api-doc.v1.yaml", "describe-extract")?.description),
      ];
      const all = [
         d,
         ...describes,
         JSON.stringify(v0).replace(/\\n|\s+/g, " "),
         JSON.stringify(v1).replace(/\\n|\s+/g, " "),
      ];
      for (const text of all) {
         for (const gone of [
            "scheme and host lower-cased, characters percent-encoded",
            "one of six fixed messages",
            "`extract-collation-unacknowledged` and `extract-watermark-unsupported`, and a cast",
            "the plan does not know",
            "whose origin type the plan knows",
         ]) {
            expect(text).not.toContain(gone);
         }
      }
      // A3: a URL's identity.
      for (const phrase of [
         "a file read by URL (a `file://` URL stays refused as an absolute path) as a warehouse table is by its name: a URL that `new URL()` cannot parse, or one with a query string or a fragment, is refused (`extract-origin-unsupported`)",
         "an `http` or `https` URL's identity is `new URL(url)` with its username and password cleared, serialized by `toString()`",
         "a URL of any scheme is refused when its text contains whitespace or a control character (`new URL()` drops them, so two keys could collide), or when the text after `scheme://` and any userinfo contains `%` or has a `/`-segment equal to `.` or `..`, never rewritten into another key; a URL of any other scheme is also refused when it carries userinfo (in `abfss://container@account` the userinfo is the container, so it is neither kept nor cleared), and otherwise its identity is `new URL(url).toString()`, which lower-cases the scheme and percent-encodes",
         "`<q> reads <url> on <conn> by a URL with userinfo: an extract reads a URL of this scheme without one, and <conn> carries the credentials`",
         "`<q> reads <url> on <conn> by a URL with a dot segment or a percent-escape: name the object by its key as written`",
      ]) {
         expect(d).toContain(phrase);
      }
      // A2 and the compare rule, in the docs and both describe routes.
      for (const text of [d, ...describes]) {
         for (const rule of [
            "A failure reaches the caller as `<conn> could not describe <q>: ` followed by one of eight fixed messages",
            "`the proxy names no remote connection`",
            "`the remote did not answer within the describe's timeout`",
            "the client logs `the remote refused its connection as an origin`",
            "The refused origin, a 400 whose `reason` is `EXTRACT_DESCRIBE_ORIGIN_REFUSED`, is not one the caller sees: the client logs `the remote refused its connection as an origin` and maps it to `extract-origin-unsupported`, its message `<conn> is a <dialect> connection, which an extract cannot read from`",
            "`the origin refused the extract query's describe or could not be reached; the remote's log has the detail`",
            "`extract-watermark-unsupported` is a load-time check of the annotation, which no describe produces, so it never crosses the proxy",
            "a cast in the same fix must be a text cast: `text`, `STRING`, `VARCHAR` or `CHAR`",
            "`the stored copy compares the column exactly; a filter, a grouping, a join or an access gate over it may answer differently`",
            '`casts to text and declares the column compare="exact": the copy compares the stored values exactly, which can answer differently from the origin\'s comparison`',
         ]) {
            expect(text).toContain(rule);
         }
      }
      // BigQuery watermarks (Malloy 0.0.441's standardsql dialect).
      expect(d).toContain(
         "On BigQuery a Malloy `timestamp` is a BigQuery `TIMESTAMP`, its bound `TIMESTAMP '…+00'`, and a `DATETIME`, which arrives as `sql native` with rawType `datetime`, takes a `DATETIME '…'` bound; any other BigQuery type is refused by its type",
      );
      for (const schemas of [v0, v1]) {
         expect(
            flat(
               schemas.ExtractManifestFields.properties?.watermark?.description,
            ),
         ).toContain(
            "On BigQuery a `timestamp` is a `TIMESTAMP`, bound `TIMESTAMP '…+00'`, and a `DATETIME` (`sql native`, rawType `datetime`) is bound `DATETIME '…'`.",
         );
      }
   });

   it("P3's latest round and the final pass's Lows: head tables, build conflicts, bytewise string watermarks, /status, eight messages", () => {
      type Op = { operationId?: string; description?: string };
      const opsOf = (file: string) =>
         Object.values(
            (
               parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as {
                  paths: Record<string, Record<string, Op>>;
               }
            ).paths,
         ).flatMap((item) => Object.values(item));
      const op = (file: string, id: string) =>
         opsOf(file).find((o) => o?.operationId === id);
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      const describes = [
         flat(op("api-doc.yaml", "post-extract-describe")?.description),
         flat(op("api-doc.v1.yaml", "describe-extract")?.description),
      ];
      const all = [
         d,
         ...describes,
         JSON.stringify(v0).replace(/\\n|\s+/g, " "),
         JSON.stringify(v1).replace(/\\n|\s+/g, " "),
      ];
      for (const text of all) {
         for (const gone of [
            "__publisher_extract_heads",
            "one of nine fixed messages",
            "never normalized",
            "Each is `extract-origin-unreachable` but the refused origin",
            "is <origin type> on <conn>, which an incremental",
         ]) {
            expect(text).not.toContain(gone);
         }
      }
      // 1: one head table per address.
      expect(d).toContain(
         "updates the one row of the address's head table, `<address>__head` in the destination schema (`generation`), to its new generation inside its transaction. DuckLake detects conflicts per table, not per row, so each address has its own table",
      );
      for (const schemas of [v0, v1]) {
         const instruction = flat(schemas.ExtractInstruction.description);
         expect(instruction).toContain(
            "DuckLake detects conflicts per table, not per row, so each address has its own table",
         );
         expect(instruction).toContain(
            "the loser fails, retryable (`extractFinding.code` `extract-build-conflict`)",
         );
      }
      // 2: the build-conflict failure, retryable.
      expect(row("| `extract-build-conflict`")).toContain(
         "| build failure | `generation <n> of <address> was not written: a concurrent build of <address> committed first. Build again` |",
      );
      expect(d).toContain(
         "`extract-build-conflict` is retryable (v0 `retryable: true`)",
      );
      expect(v1.ExtractFindingCode.enum).toContain("extract-build-conflict");
      expect(flat(propertyOf(v0.SourceFailure, "code")?.description)).toContain(
         "`extract-build-conflict` (a concurrent build of the address committed first, so nothing was written; `retryable`, its `reason` `generation <n> of <address> was not written: a concurrent build of <address> committed first. Build again`)",
      );
      // 3, 4: bytewise string watermarks; the message names the type.
      expect(d).toContain(
         "The bound is compared bytewise at the origin: Postgres `COLLATE \"C\"`, BigQuery and Snowflake `COLLATE(<col>, '')`, DuckDB as it is.",
      );
      expect(d).toContain(
         "On a dialect where Publisher cannot force a bytewise comparison, a string watermark refuses the extract at load.",
      );
      const wm = row("| `extract-watermark-unsupported`");
      expect(wm).toContain(
         '`<q>\'s watermark="<column>" is a string on <conn>, whose comparison Publisher cannot make bytewise, so its bound would not select the rows its bytewise copy replaces`',
      );
      expect(wm).toContain(
         "`<type>` is the origin type when one is known, otherwise the Malloy type",
      );
      // 5: /status under different bound entries.
      expect(row("| `awaiting_build` |")).toContain(
         "`the bound manifest names generation <n>, not yet verified on this replica`",
      );
      for (const schemas of [v0, v1]) {
         expect(
            flat(schemas.ExtractStatus.properties?.state?.description),
         ).toContain(
            "or its cached statuses were read under different bound entries (`manifestGeneration` from its bound entries, `problem` `the bound manifest names generation <n>, not yet verified on this replica`)",
         );
      }
      // L2, L3.
      for (const text of [d, ...describes]) {
         expect(text).toContain("followed by one of eight fixed messages");
         expect(text).toContain(
            "is not one the caller sees: the client logs `the remote refused its connection as an origin` and maps it to `extract-origin-unsupported`",
         );
      }
      expect(d).toContain(
         "never rewritten into another key; a URL of any other scheme is also refused when it carries userinfo",
      );
      // The bytewise string rule on the wire, in both specs.
      for (const schemas of [v0, v1]) {
         expect(
            flat(
               schemas.ExtractManifestFields.properties?.watermark?.description,
            ),
         ).toContain(
            "BigQuery and Snowflake `COLLATE(<col>, '')`, DuckDB as it is; on a dialect where Publisher cannot force a bytewise comparison, and on a Postgres server of any other encoding, a string watermark refuses the extract at load (`extract-watermark-unsupported`).",
         );
      }
   });

   it("P3's re-review: UTF8-only Postgres string watermarks, NaN in a numeric, head tables in the listing", () => {
      const d = flat(docs);
      const row = (begin: string) =>
         flat(docs.split("\n").find((l) => l.startsWith(begin)));
      expect(d).toContain(
         "On Postgres this holds only when the server's `server_encoding` is UTF8, since only then does `COLLATE \"C\"` byte order match DuckDB's code-point order; on any other encoding a string watermark refuses the extract at load.",
      );
      expect(row("| `extract-watermark-unsupported`")).toContain(
         '`<q>\'s watermark="<column>" is a string on <conn>, whose server_encoding is <encoding>, not UTF8, so COLLATE "C" does not order it as its copy\'s code points do and its bound would not select the rows its bytewise copy replaces`',
      );
      const precision = row("| `extract-precision-lost`");
      expect(precision).toContain(
         "on a Postgres `numeric` column, `<path> holds NaN on <conn>, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN`, since the copy's DECIMAL cannot hold it.",
      );
      expect(precision).toContain(
         "a SQL Server `decimal(p,0)` or a Snowflake `NUMBER(p,0)` past 18 digits (each stored as a `BIGINT`), `<path> holds <value> on <conn>, a <origin type> past the signed 64-bit range; the extract stores it as a BIGINT`",
      );
      expect(precision).toContain(
         "on a Snowflake `TIMESTAMP_TZ`, `<path> holds <value> on <conn>, a <origin type> whose instant falls outside years 1 to 9999; the extract stores timestamps in years 1 to 9999`",
      );
      expect(precision).toContain("none (`fix: []`) for NaN");
      expect(d).toContain(
         "the fifth build failure (a timestamp with a digit past the microsecond, a NaN in a Postgres `numeric` column, which the copy's DECIMAL cannot hold, an integer outside the signed 64-bit range the copy's `BIGINT` holds, an infinite date or timestamp, or a Snowflake `TIMESTAMP_TZ` instant outside years 1 to 9999)",
      );
      expect(d).toContain(
         "A head table appears in the destination's table listing beside the generation tables, and a host's garbage collection never drops a `*__head` table.",
      );
      expect(d).toContain(
         "**Garbage collection.** A host never drops a `*__head` table, which its listing of the destination shows beside the generation tables.",
      );
      for (const schemas of [v0, v1]) {
         expect(
            flat(
               schemas.ExtractManifestFields.properties?.watermark?.description,
            ),
         ).toContain(
            'Postgres `COLLATE "C"`, only on a server whose `server_encoding` is UTF8, where its byte order matches DuckDB\'s code-point order',
         );
         expect(flat(schemas.ExtractInstruction.description)).toContain(
            "A head table appears in the destination's table listing beside the generation tables, and a host's garbage collection never drops a `*__head` table.",
         );
      }
      expect(flat(propertyOf(v0.SourceFailure, "code")?.description)).toContain(
         "or a NaN in a Postgres `numeric` column, which the copy's DECIMAL cannot hold",
      );
   });

   it("the reader programming model: a query-shaped source with an extension leads; .table() supported, not primary", () => {
      const d = flat(docs);
      const opening = docs.slice(
         0,
         docs.indexOf("### Joining extracts from two connections"),
      );
      const first = opening.slice(opening.indexOf("```malloy"));
      // The opening leads with the source-extension form, not the named query.
      expect(
         first.indexOf("source: orders is pg.table('public.orders') -> {"),
      ).toBeGreaterThan(-1);
      expect(
         first.indexOf("source: orders is pg.table('public.orders') -> {"),
      ).toBeLessThan(first.indexOf("query: orders_extract"));
      expect(opening).toContain(
         "} extend {\n  measure: revenue is amount.sum()\n}",
      );
      expect(opening).not.toContain(
         "source: orders is credible.table('orders') extend",
      );
      for (const phrase of [
         "The usual form is a query-shaped source with a source extension:",
         "The query part is what is copied. The extension (its measures, joins and views) runs over the copy, and running `orders`, or any of its views, reads the copy, never the origin.",
         "A reader can also build on a named-query target:",
         "source: orders is orders_extract extend { measure: revenue is amount.sum() }",
         "The target answers from its copy, so anything built on it reads the copy, and is never live.",
         "a rename or a typo in `orders_extract` fails to compile, and the reader's field types come from the query.",
         "The copy can also be read by its table name, `<connection>.table('<name>')` (`credible.table('orders')` above), in a model of the declaring package. It is supported, with the rules below, but it is not the primary model",
         "## Readers are bound at load `credible.table('orders')` in a package that declares the extract compiles to that package's own table",
         "- **Potential future work.** - `into=` optional: `#(extract)` alone defaults the table to the target's name in the package's managed connection.",
         "A load warning, with a new code that needs sign-off, when a package that declares extracts reads `<connection>.table('<name>')` and `<name>` matches no declared `into=`, catching a typo in the string form.",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("a cross-connection join over two extracts, in the source-extension form", () => {
      const d = flat(docs);
      const section = docs.slice(
         docs.indexOf("### Joining extracts from two connections"),
         docs.indexOf("## Readers are bound at load"),
      );
      for (const block of [
         `#(extract) into="credible.accounts" freshness.window="1d"
source: accounts is sf.table('CRM.PUBLIC.ACCOUNTS') -> {
  select:
    account_id is ACCOUNT_ID
    #(column) compare="exact"
    region is REGION
} extend {
  primary_key: account_id
}`,
         `#(extract) into="credible.orders" freshness.window="1h"
source: orders is pg.table('public.orders') -> {
  select: id, account_id, amount, created_at
} extend {
  join_one: accounts with account_id
  measure: revenue is amount.sum()
}`,
      ]) {
         expect(section).toContain(block);
      }
      expect(section.indexOf("source: accounts is")).toBeLessThan(
         section.indexOf("source: orders is"),
      );
      expect(section).not.toContain("query: orders_x");
      for (const phrase of [
         "This compiles because both extracts re-root onto one connection, `credible`",
         "is refused by Malloy's cross-connection rule.",
         "If either copy is missing or expired, the query answers 409 for the whole query, never half-live: neither side falls back to its origin.",
         "Each extract builds on its own schedule, so the two sides can come from different moments, and nothing pins them to one point in time.",
         "Text join keys compare exactly in the copy",
         "A join in the extension is not part of what is copied, so it does not make either extract read the other's origin.",
      ]) {
         expect(d).toContain(phrase);
      }
   });

   it("gates: only the copied query part refuses; gates on the target source apply per caller over the copy", () => {
      const d = flat(docs);
      const all = [
         d,
         JSON.stringify(v0).replace(/\\n|\s+/g, " "),
         JSON.stringify(v1).replace(/\\n|\s+/g, " "),
      ];
      for (const text of all) {
         expect(text).not.toContain(
            "If it, or anything upstream of it, reads a given",
         );
         expect(text).not.toContain(
            "read it where the extract is read, on a source over its target's .table(), not in the extract query",
         );
         expect(text).not.toContain(
            "one that reads a given, or passes through a gated source at any depth",
         );
      }
      for (const phrase of [
         "Only the copied query part counts: if it reads a given (`$NAME`) or passes through a gated source (`#(access_filter)`, `#(authorize)`, a row-level gate), through its own sources and their extend/derive chains, joins included, the package's load fails (`extract-caller-dependent`)",
         "A gate or a given on the target source itself, or in its extension (written outside the copied `-> { … }` part), does not refuse the extract: it is enforced at query time, per caller, over the copy.",
         "so an `#(authorize)` or an `#(access_filter)` evaluated over it is as strict as it is live.",
         "The gates sit on `orders`, outside the copied `-> { … }` part, so the extract is built for no caller and is not refused. They apply per caller over the copy",
      ]) {
         expect(d).toContain(phrase);
      }
      const section = docs.slice(
         docs.indexOf("### Gates on an extract's source"),
         docs.indexOf("### Joining extracts from two connections"),
      );
      for (const line of [
         '#(extract) into="credible.orders" freshness.max="1d"',
         "#(authorize) 'analyst' = $ROLE",
         "#(access_filter) tenant in $TENANTS",
         "source: orders is pg.table('public.orders') -> {",
         "} extend {",
      ]) {
         expect(section).toContain(line);
      }
      const row = flat(
         docs
            .split("\n")
            .find((l) => l.startsWith("| `extract-caller-dependent`")),
      );
      expect(row).toContain(
         "put the gate or the given on <q>'s source, in its extension, or on a source built on <q>, outside the copied query part",
      );
      expect(row).toContain(
         "a gate or given on the target source itself or in its extension is enforced per caller over the copy and refuses nothing",
      );
      for (const schemas of [v0, v1]) {
         expect(flat(schemas.ExtractPlan.description)).toContain(
            "A gate or a given on the target source itself, or in its extension (outside the copied `-> { … }` part), refuses nothing: it is enforced per caller over the copy, which holds the same rows, so it is as strict as it is live.",
         );
      }
   });

   it("a stored source over an extract's reader is refused alone, under its own mechanism's code, never the load", () => {
      const d = flat(docs);
      const row = flat(
         docs
            .split("\n")
            .find((l) => l.startsWith("| the mechanism's `*-not-built` |")),
      );
      expect(row).toMatch(
         /^\| the mechanism's `\*-not-built` \| stored-source refusal \|/,
      );
      expect(row).toContain(
         "`extract_reader_stored` / `EXTRACT_READER_STORED`",
      );
      for (const phrase of [
         "`<name> stores a table over <reader>, which reads the extract into <target>: an extract's refresh would not rebuild it. Query <reader> itself, which is answered from the extract, or store over the extract query's own source`",
         "`st_over stores a table over st_reader, which reads the extract into credible.st_q: …`",
         "a `#(materialize)`, `#(rollup)` or `#@ persist` source that builds on, derives from or joins a definition reading an extract's target, by name or through `.table()`",
         "decided from the text, before any catalog read",
      ]) {
         expect(row).toContain(phrase);
      }
      for (const phrase of [
         "**Refused stored sources.** One reason refuses a stored source, not an extract, and never fails the load: the annotation is valid, but the table cannot be built, so only that source is refused and the package keeps loading and serving everything else.",
         "Its warning code and route are the stored source's own mechanism's, as any other refusal of it: `materialize-not-built` on route `materialize` for a `#(materialize)` source (and a `#@ persist` source, its synonym), `rollup-not-built` on route `rollup` for a `#(rollup)` rollup, and, for a persisted view or query, `materialize-view-not-built` or `materialize-query-not-built` on route `materialize` when written `#(materialize)`, `persist-view-not-built` or `persist-query-not-built` on route `@` when written `#@ persist`.",
         "It appears in `BuildPlan.refusedSources` with `reason` `extract_reader_stored` (v0) or `EXTRACT_READER_STORED` (v1)",
         "`<file>:<line>: [<code>] <message>` (severity `warn`, 1-based line)",
         "The refused source is not stored: a query on it runs over the extract's copy, never the origin.",
         "over a rewritten base is refused alone (`rollup-not-built`, reason `extract_reader_stored`, naming both fixes: drop the rollup, or drop `storage=` from the base); the package keeps loading.",
         "A stored table that is not an extract over a rewritten source is refused alone (its own mechanism's `*-not-built` code, reason `extract_reader_stored`); the package keeps loading.",
      ]) {
         expect(d).toContain(phrase);
      }
      // No longer a load-failing declaration finding.
      const declarations = docs.slice(
         docs.indexOf("**Declaration findings fail the load**"),
         docs.indexOf("**The outcome rule.**"),
      );
      expect(declarations).not.toContain("extract-reader-stored");
      expect(d).not.toContain("| `extract-reader-stored` | declaration |");
      expect(d).not.toContain(
         "a stored table that is not an extract over it, a rollup over it",
      );
      expect(d).not.toContain(
         "over a rewritten base fails the load (`extract-reader-stored`",
      );
      expect(d).not.toContain(
         "over a rewritten source fails the load (`extract-reader-stored`)",
      );
      // Both enums carry the reason.
      expect(v0.RefusedSource.properties?.reason?.enum).toContain(
         "extract_reader_stored",
      );
      expect(v1.RefusalReason.enum).toContain("EXTRACT_READER_STORED");
      expect(flat(v0.RefusedSource.properties?.reason?.description)).toContain(
         "Only that source is refused, never the package's load",
      );
      expect(flat(v1.RefusalReason.description)).toContain(
         "only that source is refused, never the version's load",
      );
      expect(v0.ExtractFindingCode.enum).not.toContain("extract-reader-stored");
      expect(v1.ExtractFindingCode.enum).not.toContain("extract-reader-stored");
      // The retired code is named nowhere.
      expect(d).not.toContain("extract-reader-stored");
   });

   it("a .table() path names an extract target in main, however it is spelled", () => {
      const bound = flat(
         docs.slice(
            docs.indexOf("## Readers are bound at load"),
            docs.indexOf("## Targets, and running them"),
         ),
      );
      expect(bound).toContain(
         "In a package that declares extracts, a `.table()` path names an extract target `<t>` as the managed connection resolves it in `main`: `<connection>.table('<t>')`, `('main.<t>')`, `('<connection>.<t>')` and `('<connection>.main.<t>')` all name it, case-insensitively, even when the managed connection has a readable schema named `<connection>`",
      );
      expect(bound).toContain(
         "a path that names no target and is ambiguous in that way (`<connection>.<t>` where `<connection>` is also a readable schema) is refused.",
      );
   });

   it("docs/extracts.md words every finding code with its class", () => {
      const codes = [
         ...(v1.ExtractFindingCode.enum ?? []),
         "extract-collation-order",
         "extract-not-query",
         "extract-invalid",
         "extract-unparseable",
         "extract-unknown-key",
         "extract-into-invalid",
         "extract-target-duplicate",
         "extract-refined",
         "extract-in-notebook",
         "extract-and-stored",
         "extract-destination-unconfigured",
         "extract-origin-unconfigured",
         "extract-merge-key-invalid",
         "extract-merge-key-not-unique",
         "extract-merge-key-null",
         "extract-generation-unconfirmed",
         "extract-build-conflict",
      ];
      for (const code of codes) {
         expect(docs).toMatch(
            new RegExp(
               `^\\| \`${code}\`[^|]*\\| (declaration|refusal|notice|build failure|stored-source refusal)`,
               "m",
            ),
         );
      }
      // Retired names are named nowhere in the docs.
      expect(docs).not.toContain("extract-compare-invalid");
   });

   it("keeps the declaration codes out of the API's ExtractFindingCode", () => {
      for (const code of [
         "column-invalid",
         "column-unknown-key",
         "column-unparseable",
         "extract-unparseable",
         "extract-invalid",
      ]) {
         expect(v0.ExtractFindingCode.enum).not.toContain(code);
         expect(v1.ExtractFindingCode.enum).not.toContain(code);
      }
   });
});
