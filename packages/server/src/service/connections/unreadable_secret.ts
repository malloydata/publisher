// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The refusal of a stored secret the store could not decrypt, wherever a
 * config is about to reach a driver: a lookup, a DuckLake attach, a build's
 * federated source, a request to another Publisher.
 */

import { ConnectionSecretUnreadableError } from "../../errors";
import { unreadableSecretField } from "../../storage/sealed_values";

/**
 * Throw for a `config` holding a secret the store could not decrypt, which
 * reads as its envelope (storage/sealed_values.ts), naming `name` and the
 * field, never the value. Called before anything of the config is used: a
 * driver would send the envelope to the database as the credential.
 */
export function refuseUnreadableSecret(
   name: string | undefined,
   config: object | undefined,
): void {
   const field = unreadableSecretField(config);
   if (field !== undefined) {
      throw new ConnectionSecretUnreadableError(name ?? "", field);
   }
}
