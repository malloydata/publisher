// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's answers for its stored tables' text addresses
 * (`BuildPlanPackage.storedAddressPort`): its definitions' texts and files
 * (stored_address_files.ts), and each connection's `storedIdentity/1`, read
 * from the connection as built.
 */

import type { Connection } from "@malloydata/malloy";
import type { components } from "../../api";
import {
   storedIdentity,
   type UnknownConnectionKeys,
} from "../address/stored_identity";
import {
   connectionConfigOf,
   connectionTypeOf,
} from "../connections/connection_type";
import type { StoredAddressPort } from "../materialization/domain/plan_input";
import { recordedDriverDigest } from "../connections/secret_free_digest";
import { storedAddressFilesOf } from "./stored_address_files";

type ApiConnection = components["schemas"]["Connection"];

/** Connection `name`'s stored identity, from `connection` as built. */
export function connectionStoredIdentity(
   name: string,
   connection: Connection,
   unknownKeys: UnknownConnectionKeys,
): string {
   const config =
      (connectionConfigOf(connection) as ApiConnection | undefined) ??
      ({ name, type: connectionTypeOf(connection) } as ApiConnection);
   return storedIdentity(config, {
      driverDigest: () => recordedDriverDigest(connection),
      unknownKeys,
   });
}

export async function storedAddressPortOf(
   pkg: Parameters<typeof storedAddressFilesOf>[0] & {
      unknownKeys: UnknownConnectionKeys;
   },
): Promise<StoredAddressPort> {
   const { unknownKeys, ...files } = pkg;
   return {
      ...(await storedAddressFilesOf(files)),
      connectionIdentity: (name, connection) =>
         connectionStoredIdentity(name, connection, unknownKeys),
   };
}
