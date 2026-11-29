// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deployment switches materialization reads, as one type, so a pure rule
 * takes the ones it needs as an input rather than reading the environment.
 * The gate policy takes a part of it (`GateSwitches`), always the constant
 * `DEPLOYED_GATE_SWITCHES`; nothing yet reads the whole value at once.
 */
export interface Switches {
   /**
    * Always true: `materialize.enabled` was removed, with its off position.
    * Kept so the gate policy's frozen, reviewed rows keep their labels.
    */
   readonly materialize: boolean;
   /**
    * Whether a gated source's stored tables may answer past its gate beyond
    * own-gate keeping. Always false in a deployment
    * (`DEPLOYED_GATE_SWITCHES`); the pure policy keeps it as an input so its
    * reviewed rows stay pinned.
    */
   readonly gatedSources: boolean;
   /**
    * `persist.addressIncludesDestination`
    * (`PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION`).
    */
   readonly addressIncludesDestination: boolean;
}
