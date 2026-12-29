// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's answers for its stored tables' text addresses
 * (`BuildPlanPackage.storedAddressPort`): its definitions' texts and files
 * (stored_address_files.ts), and each connection's `storedIdentity/1`, read
 * from the connection as built.
 */

import type { Connection, MalloyConfig } from "@malloydata/malloy";
import type { components } from "../../api";
import {
   storedIdentity,
   type UnknownConnectionKeys,
} from "../address/stored_identity";
import {
   connectionAsConfigured,
   connectionConfigNamed,
   connectionConfigOf,
   connectionTypeOf,
} from "../connections/connection_type";
import { PACKAGE_SANDBOX_CONNECTION } from "../connections/connection_config";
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

/**
 * {@link connectionStoredIdentity} of connection `name` of a package's
 * `malloyConfig`, from its settings alone: nothing is opened, a DuckDB
 * database and the package's sandbox included, and the host's `fingerprint`
 * is never read. Undefined where only a lookup can tell; throws, as a lookup
 * does, for a connection whose secret cannot be read.
 */
export async function configuredStoredIdentity(
   malloyConfig: MalloyConfig,
   name: string,
   options: {
      unknownKeys: UnknownConnectionKeys;
      /** The package declares extracts into it, so a digest is its own. */
      extractBound: boolean;
   },
): Promise<string | undefined> {
   const { unknownKeys, extractBound } = options;
   const connection =
      name === PACKAGE_SANDBOX_CONNECTION
         ? undefined
         : await connectionAsConfigured(malloyConfig, name);
   if (connection && !extractBound) {
      return connectionStoredIdentity(name, connection, unknownKeys);
   }
   // Its settings, for one that names its data by them.
   const config =
      name === PACKAGE_SANDBOX_CONNECTION
         ? { name, type: "duckdb" }
         : connectionConfigNamed(malloyConfig, name);
   if (!config) return undefined;
   let needsDigest = false;
   const identity = storedIdentity(config as ApiConnection, {
      driverDigest: () => {
         needsDigest = true;
         return "";
      },
      unknownKeys,
   });
   return needsDigest ? undefined : identity;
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
