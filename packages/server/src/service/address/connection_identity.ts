// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `connectionIdentity/1`: where a connection points and who logs in, as one
 * digest. Something read through a connection counts only while this is
 * unchanged.
 *
 * It is `storedIdentity/1`'s fields and the `principal` ones, from the same
 * table of classes: a user, a role, an auth client, an impersonated account,
 * a kind of login. An address leaves those out on purpose, since a table's
 * rows do not depend on who built it; what a login may read does.
 *
 * The digest is one way, so a stored one does not show the login; and no
 * secret goes in, nor the id of a key, which changes with its secret.
 *
 * Some settings do not tell where they point (`storedIdentity` then has only
 * the driver's digest) or who logs in (only a secret does). Such a connection
 * is told apart from an edited one by all of its settings, in this process
 * alone: that identity is never stored, and never logged, since it covers the
 * secrets.
 *
 * A login that the server's own environment gives (Google's default
 * credentials, an S3 provider chain, a `PGUSER`) is in no setting. Another one
 * after a restart is not seen here, only by the next check.
 *
 * Also here, as the identity reads it: which settings make a storage
 * destination the same one ({@link destinationPlace}).
 */

import { randomUUID } from "crypto";
import type { components } from "../../api";
import { HASHED_CLASSES } from "./connection_classes";
import { CONNECTION_DEFAULTS_VERSION } from "./connection_defaults";
import { canonicalJson, digest } from "./digest";
import { locatingFields, UnknownConnectionKeys } from "./stored_identity";

type ApiConnection = components["schemas"]["Connection"];

const CONNECTION_IDENTITY_VERSION = "connectionIdentity/1";

/** `principal` fields that do not say who logs in to the database. */
const NOT_THE_LOGIN: ReadonlySet<string> = new Set([
   // Ids of keys.
   "keyId",
   "accessKeyId",
   // What a session may do, which is judged where it is used.
   "readableSchemas",
   "readOnly",
]);

/** Secrets that alone say who logs in, wherever a configuration holds one. */
const LOGIN_IN_SECRET: ReadonlySet<string> = new Set([
   "serviceAccountKeyJson",
   "token",
   "accessToken",
   "peakaKey",
]);

/** Unknown keys are logged where a stored identity is read. */
const quiet = new UnknownConnectionKeys(() => {});

/** Drawn anew by each process, so an identity made with it means nothing in another. */
const thisProcess = randomUUID();

export interface ConnectionIdentity {
   /** Equal for the same place and login. */
   value: string;
   /** False: it holds in this process alone, and must not be stored. */
   lasting: boolean;
}

/**
 * `config`'s identity; `destinations` are the storage destinations it reads
 * through.
 */
export function connectionIdentity(
   config: ApiConnection,
   destinations: readonly ApiConnection[] = [],
): ConnectionIdentity {
   const lasting = lastingIdentity(config, destinations);
   return lasting !== undefined
      ? { value: lasting, lasting: true }
      : {
           value: digest([
              "connectionInProcess",
              thisProcess,
              config,
              destinations,
           ]),
           lasting: false,
        };
}

function lastingIdentity(
   config: ApiConnection,
   destinations: readonly ApiConnection[],
): string | undefined {
   if (holdsLoginSecret(config)) return undefined;
   const fields = locatingFields(
      config,
      quiet,
      (fieldClass, path) =>
         HASHED_CLASSES.has(fieldClass) ||
         (fieldClass === "principal" && namesLogin(path)),
   );
   const places = destinations.map(destinationPlace);
   if (fields === undefined || places.includes(undefined)) return undefined;
   return digest([
      CONNECTION_IDENTITY_VERSION,
      CONNECTION_DEFAULTS_VERSION,
      fields,
      places.map(canonicalJson).sort(),
   ]);
}

/** A tunnel's user (`proxy`) opens the way to the database, and logs in to none. */
const namesLogin = (path: string): boolean =>
   !path.startsWith("proxy.") &&
   !NOT_THE_LOGIN.has(path.slice(path.lastIndexOf(".") + 1));

function holdsLoginSecret(value: unknown): boolean {
   if (typeof value !== "object" || value === null) return false;
   return Object.entries(value).some(
      ([key, inner]) =>
         (LOGIN_IN_SECRET.has(key) &&
            typeof inner === "string" &&
            inner.trim() !== "") ||
         holdsLoginSecret(inner),
   );
}

interface Files {
   bucketUrl?: string;
   s3Connection?: { endpoint?: string };
   azureConnection?: { accountName?: string };
}

/** Where a storage destination's tables are. Two with equal places are the same destination. */
interface DestinationPlace {
   /**
    * Its files path, with what says whose that path is: a custom S3 endpoint,
    * an Azure account. Absent where the settings name none of them.
    */
   files?: Files;
   /** The catalog's database, and the schema in it that holds the catalog. */
   database?: string;
   metadataSchema: string;
   /** The schema the tables are in. */
   destinationSchema: string;
   /**
    * The catalog's server, only where no files path is set: with one, the
    * same files under a server of another name are the same tables.
    */
   server?: { host?: string; port?: number };
}

/**
 * `destination`'s place; its credentials, and how it is reached, are no part
 * of it. Undefined where its settings do not name the catalog's database.
 */
export function destinationPlace(
   destination: ApiConnection,
): DestinationPlace | undefined {
   type Lake = {
      storage?: Files;
      catalog?: {
         postgresConnection?: {
            host?: string;
            port?: number;
            databaseName?: string;
         };
         metadataSchema?: string;
      };
   };
   const lake = locatingFields(destination, quiet, (fieldClass) =>
      HASHED_CLASSES.has(fieldClass),
   )?.ducklakeConnection as Lake | undefined;
   if (lake === undefined) return undefined;
   const catalog = lake.catalog?.postgresConnection;
   return {
      files: lake.storage,
      database: catalog?.databaseName,
      metadataSchema: lake.catalog?.metadataSchema ?? "public",
      destinationSchema:
         destination.ducklakeConnection?.destinationSchema?.trim() || "main",
      ...(lake.storage?.bucketUrl === undefined
         ? { server: { host: catalog?.host, port: catalog?.port } }
         : {}),
   };
}

/**
 * Whether `a` and `b` are the same destination, so that an edit from one to
 * the other moves no table. One whose place its settings do not tell is the
 * same only as itself, unedited.
 */
export function sameDestination(a: ApiConnection, b: ApiConnection): boolean {
   return (
      canonicalJson(destinationPlace(a) ?? a) ===
      canonicalJson(destinationPlace(b) ?? b)
   );
}
