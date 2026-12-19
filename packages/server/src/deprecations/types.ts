// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The shape of a deprecation register entry (registry.ts). Type-only, and
 * importing nothing, so the register can be read by a generator or a release
 * script without loading the server.
 */

/** A Publisher version, `x.y.z`. */
export type Release = `${number}.${number}.${number}`;

/**
 * When an old form must stop being accepted: a minor (`x.y.0`, since a removal
 * is breaking), `1.0.0`, or the announced v0 retirement
 * (docs/publisher-v1.md, A18).
 */
export type RemovalPoint = Release | "v0-retirement";

/** A dated move of `removeIn`, the only way it moves. */
export interface Slip {
   readonly from: RemovalPoint;
   readonly to: RemovalPoint;
   /** `yyyy-mm-dd`, never in the future. */
   readonly date: `${number}-${number}-${number}`;
   readonly reason: string;
   readonly approvedBy: string;
}

/**
 * Who must change first before the old form can go: a host, or Publisher
 * itself when the removal needs work of its own that has not landed.
 */
export interface WaitsOn {
   readonly party: "service" | "db-publisher" | "publisher";
   /** What has to change over there, naming a file or a PR. */
   readonly note: string;
   readonly slips?: readonly Slip[];
}

/** Where an old form lives. */
export type Surface =
   | "setting"
   | "api-route"
   | "api-field"
   | "api-value"
   | "annotation"
   | "manifest"
   | "console"
   | "log-code";

/**
 * What the server does with the old form today: reads it as before
 * (`accepted`), reads it with a warning (`warns`), accepts and ignores it
 * (`ignored`), or refuses it (`refused`).
 */
export type Stage = "accepted" | "warns" | "ignored" | "refused";

/**
 * `deprecation`: an old form on its way out. `tombstone`: an old form already
 * refused or ignored, whose message (and exact rewrite) goes at `removeIn`,
 * when it is due like any entry. `guard`: refused permanently, never due.
 *
 * A tombstone's refusal outlives its message: the PR that removes the
 * message turns the row into a `guard`, whose generic refusal is read from
 * the register, so the old form keeps failing rather than reading as unknown.
 */
export type Kind = "deprecation" | "tombstone" | "guard";

/**
 * The warning a use logs. `text` is the log line, kept as it was before the
 * register except where the release it names changes; match on `code`, not
 * on the text. `{{name}}` is filled from the call's `vars`.
 * `code`, when set, is the log line's `code` field and the start of the
 * lineage it is logged once for.
 */
export interface Warning {
   readonly code?: string;
   readonly text: string;
}

/**
 * One counted use: a `feature` label of `publisher_deprecated_usage_total`,
 * where it is counted, and what it logs and links.
 */
export interface Use {
   /** The counter's `feature` label. Stable: dashboards read it. */
   readonly feature: string;
   /** Where the count is taken, in words, for the generated docs. */
   readonly countedAt: string;
   readonly warning?: Warning;
   /** The `Link: <…>; rel="deprecation"` target of a deprecated response. */
   readonly link?: string;
   /**
    * Package warning codes that count this feature once each, per package
    * load accepted for serving.
    */
   readonly findingCodes?: readonly string[];
}

export interface Deprecation {
   /** Stable kebab id: the docs anchor, and what a comment names (`deprecation:<id>`). */
   readonly id: string;
   readonly kind: Kind;
   readonly surface: Surface;
   readonly oldForm: string;
   readonly replacement: string;
   readonly stage: Stage;
   readonly deprecatedIn: Release;
   readonly removeIn: RemovalPoint;
   readonly waitsOn?: WaitsOn;
   /** How a use is counted; empty only with `uncountedBecause`. */
   readonly uses: readonly Use[];
   readonly uncountedBecause?: string;
   /** Where the migration is written, a path from the repository root. */
   readonly docs: string;
}
