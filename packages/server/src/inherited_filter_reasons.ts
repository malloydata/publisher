// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Why an inherited `where:` could not be verified on the executed source, as
 * the denial's reason class says it (never its text, which names the model's
 * fields): a field it reads is defined again (`rename:`, `except:`, a new
 * definition); it reads through a join whose inputs are not recorded; the
 * source that declares it could not be resolved from this model; it is
 * nested past a resolution bound, or its proof leads back to itself; or the
 * check itself failed unexpectedly (an error that is none of its refusals).
 */
export const INHERITED_FILTER_REASONS = [
   "redefined_field",
   "unrecorded_join",
   "unresolved_declaration",
   "resolution_bound",
   "check_failed",
] as const;
export type InheritedFilterReason = (typeof INHERITED_FILTER_REASONS)[number];

/**
 * The reasons that only say the check could not follow the filter. The other
 * two are not a missing proof: `redefined_field` found the filter reading
 * another field, and `check_failed` is the check itself failing.
 */
export const UNFOLLOWED_FILTER_REASONS: ReadonlySet<InheritedFilterReason> =
   new Set(["unrecorded_join", "unresolved_declaration", "resolution_bound"]);
