// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The fixed corpus of get_context requests the retrieval replay sends. Each
 * case is one call, or a short sequence of calls that belong together (a
 * page and the calls for the pages after it); its snapshot is
 * `tests/goldens/retrieval_replay/<id>.json`.
 *
 * Add a case at the end, run the replay with UPDATE_GOLDENS=1, and commit the
 * new snapshot. Never change a case's request in place: give the new request a
 * new id, so the diff shows a new snapshot rather than a rewritten one.
 *
 * A target's search_text may carry a reserved `zz...` word, and a
 * user_prompt a `[replay: ...]` directive, that asks the stand-in chat model
 * for a harder reply (stand_ins.ts; docs/retrieval-replay.md lists them).
 */

/** The environment every loaded package is in. */
export const ENVIRONMENT = "replay";

/** The packages the replay loads, each from a committed fixture under `tests/fixtures/`. */
export interface ReplayPackage {
   /** The fixture directory, under tests/fixtures. */
   fixture: string;
}

/** Dimensions tagged #(index), for the stored-value cases. */
export const VALUES_PACKAGE = "replay-values";
/** A star, two extensions of its fact, four islands; its manifest sets retired perSource keys. */
export const CLUSTERS_PACKAGE = "replay-clusters";

export const PACKAGES: Record<string, ReplayPackage> = {
   [VALUES_PACKAGE]: { fixture: "retrieval-replay-values" },
   [CLUSTERS_PACKAGE]: { fixture: "retrieval-replay-clusters" },
};

/**
 * Packages a listing shows that are not loaded, by name and description
 * only: one beside the loaded packages, and one in a second environment, so
 * a listing spans more than one. Listed, never searched.
 */
export const LISTED_ONLY: Record<string, Record<string, string>> = {
   [ENVIRONMENT]: {
      "replay-listed-only":
         "A package the retrieval replay lists by name and description and never loads.",
   },
   "replay-second-environment": {
      "replay-listed-in-second-environment":
         "A package in a second environment, which the retrieval replay lists and never loads.",
   },
};

const valuesScope = { environment: ENVIRONMENT, package: VALUES_PACKAGE };
const clustersScope = { environment: ENVIRONMENT, package: CLUSTERS_PACKAGE };

export interface ReplayCase {
   /** The snapshot's file name; kebab-case, never reused. */
   id: string;
   /** What the case covers. */
   about: string;
   /** The get_context arguments, sent as written (through the tool's input schema). */
   params?: Record<string, unknown>;
   /** Several calls, in order, recorded together: a page and the pages after it. */
   steps?: Array<Record<string, unknown>>;
}

/**
 * One case per behaviour that only a whole request can show. Everything else
 * the engine does is pinned by the unit specs under src/retrieval and
 * src/mcp (docs/retrieval-replay.md, "What the corpus covers").
 */
export const CASES: readonly ReplayCase[] = [
   {
      id: "clusters-three-joins-away",
      about: "A measure on orders and a dimension three joins away (orders, customer, city, state): orders and its extensions hold no field of their own for it, so they serve customer.city_row.state_row.census_region_name and one more joined field; cities keeps its own city_name, and customers serves the joined field.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "order total" },
            { target_type: "dimension", search_text: "census region name" },
         ],
         scopes: [clustersScope],
      },
   },
   {
      id: "source-target-alone-and-beside-a-field-target",
      about: "A source target alone, then beside a measure target: a source target is asked in no pick call (alone, the request makes only the ordering call), its results are the cards its search found, each carrying the target in its own matched_targets, and beside a field target it counts in box 4's keep like any target.",
      steps: [
         {
            search_targets: [
               { target_type: "source", search_text: "customer accounts" },
            ],
            scopes: [clustersScope],
         },
         {
            search_targets: [
               { target_type: "source", search_text: "customer accounts" },
               { target_type: "measure", search_text: "order total" },
            ],
            scopes: [clustersScope],
         },
      ],
   },
   {
      id: "value-indexed-city",
      about: "A stored-value target beside its dimension target, over #(index) values (synthetic package).",
      params: {
         search_targets: [
            { target_type: "dimension", search_text: "city the store is in" },
            { target_type: "dimensional_value", search_text: "Denver" },
         ],
         scopes: [valuesScope],
      },
   },
   {
      id: "dimension-example-values",
      about: "A dimension target with example_values (synthetic package): each example is searched as a stored value, the pick prompt lists the examples and quotes the values they matched, and the picked dimension returns only those values, each naming its example as search_text.",
      params: {
         search_targets: [
            {
               target_type: "dimension",
               search_text: "what kind of item was bought",
               example_values: ["outerwear", "jeans"],
            },
            { target_type: "measure", search_text: "number of visits" },
         ],
         scopes: [valuesScope],
      },
   },
   {
      id: "search-without-package",
      about: "A ranked search that names no package on a server with several.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "total revenue" },
         ],
      },
   },
   {
      id: "list-source-fields-paged",
      about: "A source in scopes and no targets lists its fields (its own, then those reached through its joins, each group alphabetical); limit cuts the page and next_entity_offset points at the next, which entity_offset fetches in the same order.",
      steps: [
         { scopes: [{ ...clustersScope, source: "customers" }], limit: 3 },
         {
            scopes: [{ ...clustersScope, source: "customers" }],
            limit: 3,
            entity_offset: 3,
         },
      ],
   },
   {
      id: "givens-undeclared-name-refused",
      about: "A search whose givens name one that no source in scope declares: the call is refused before any search, naming it.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "order total" },
         ],
         scopes: [clustersScope],
         givens: { REGION: "west" },
      },
   },
   {
      id: "pick-call-fails-for-the-only-holder",
      about: "The pick call of freight, the only source holding freight cost, fails twice ([replay: fail pick freight]): freight cost is not reported as unresolved; freight is served in the ordering call's place with its top hits for it, unjudged and marked so in matched_targets, and a warning names freight.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "order total" },
            { target_type: "measure", search_text: "freight cost" },
         ],
         scopes: [clustersScope],
         user_prompt:
            "Order total and freight cost [replay: fail pick freight]",
      },
   },
   {
      id: "order-call-invalid",
      about: "The ordering call names no kept source ([replay: order invalid]): the cards keep box 4's order.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "order total" },
            { target_type: "measure", search_text: "freight cost" },
         ],
         scopes: [clustersScope],
         user_prompt: "Order total and freight cost [replay: order invalid]",
      },
   },
   {
      id: "not-found-target-unresolved",
      about: "A target the model does not hold: no field is picked for it, so it is in unresolved_targets and no card stands in for it.",
      params: {
         search_targets: [
            { target_type: "measure", search_text: "rainfall millimetres" },
         ],
         scopes: [clustersScope],
      },
   },
];
