// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The deployment switches materialization reads, as one type, so a pure rule
 * takes the ones it needs as an input rather than reading the environment.
 * The rules take a part of it today (`GateSwitches`, read at a shell by
 * `gateSwitches()` in `config.ts`); nothing yet reads the whole value at once.
 */
export interface Switches {
   /**
    * Always true: `materialize.enabled` was removed, with its off position.
    * Kept so the gate policy's frozen, reviewed rows keep their labels.
    */
   readonly materialize: boolean;
   /**
    * Whether a gated source's stored tables may answer past its gate beyond
    * own-gate keeping. Always false in a deployment (`gateSwitches()`); the
    * pure policy keeps it as an input so its reviewed rows stay pinned.
    */
   readonly gatedSources: boolean;
   /**
    * `persist.addressIncludesDestination`
    * (`PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION`).
    */
   readonly addressIncludesDestination: boolean;
}
