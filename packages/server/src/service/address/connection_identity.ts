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
 * destination the same one ({@link destinationPlace}), and the digest of where
 * a build wrote its files ({@link buildPlaceDigest}).
 */

import { randomUUID } from "crypto";
import type { components } from "../../api";
import { HASHED_CLASSES } from "./connection_classes";
import { CONNECTION_DEFAULTS_VERSION } from "./connection_defaults";
import { canonicalJson, digest } from "./digest";
import {
   canonicalUrl,
   locatingFields,
   UnknownConnectionKeys,
} from "./stored_identity";

type ApiConnection = components["schemas"]["Connection"];

const CONNECTION_IDENTITY_VERSION = "connectionIdentity/1";
const DESTINATION_PLACE_SCHEME = "destinationPlace/1";
const BUILD_PLACE_SCHEME = "publisher-build-place/1";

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
 * through. Its `targetTag` is no part of either form.
 */
export function connectionIdentity(
   { targetTag: _t, ...config }: ApiConnection,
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

/** Where a destination's files are, each part in one spelling, absent where unset. */
interface Files {
   bucketUrl?: string;
   /** A custom S3 endpoint and an Azure account: whose `bucketUrl` it is. */
   endpoint?: string;
   account?: string;
}

/** Where a storage destination's tables are. Two with equal places are the same destination. */
interface DestinationPlace {
   files: Files;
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

/** The settings that say where a lake's catalog is, defaults filled in. */
interface LakeCatalog {
   catalog?: {
      postgresConnection?: {
         host?: string;
         port?: number;
         databaseName?: string;
      };
      metadataSchema?: string;
   };
}

function lakeOf(destination: ApiConnection): LakeCatalog | undefined {
   return locatingFields(destination, quiet, (fieldClass) =>
      HASHED_CLASSES.has(fieldClass),
   )?.ducklakeConnection as LakeCatalog | undefined;
}

/**
 * `destination`'s place; its credentials, and how it is reached, are no part
 * of it. Undefined where its settings do not name the catalog's database.
 */
export function destinationPlace(
   destination: ApiConnection,
): DestinationPlace | undefined {
   const lake = lakeOf(destination);
   if (lake === undefined) return undefined;
   const catalog = lake.catalog?.postgresConnection;
   const files = filesOf(destination);
   return {
      files,
      database: catalog?.databaseName,
      metadataSchema: lake.catalog?.metadataSchema ?? "public",
      destinationSchema:
         destination.ducklakeConnection?.destinationSchema?.trim() || "main",
      ...(files.bucketUrl === undefined
         ? { server: { host: catalog?.host, port: catalog?.port } }
         : {}),
   };
}

/** Where `destination`'s files are, from the settings of its files alone. */
function filesOf(destination: ApiConnection): Files {
   const storage = destination.ducklakeConnection?.storage;
   return {
      bucketUrl: spelled(storage?.bucketUrl, filesPath),
      endpoint: spelled(storage?.s3Connection?.endpoint, endpointSpelling),
      account: spelled(storage?.azureConnection?.accountName, (name) =>
         name.toLowerCase(),
      ),
   };
}

/** `text` as `spelling` writes it; undefined where it is blank or unset. */
function spelled(
   text: string | undefined,
   spelling: (text: string) => string,
): string | undefined {
   const trimmed = text?.trim();
   return trimmed ? spelling(trimmed) : undefined;
}

/**
 * A files path in one spelling. Azure's `abfss://container@account/…` is
 * read as `abfss://account/container/…`, which names the same files: what
 * stands before the `@` is part of the place there, not a login. A `?` or a
 * `#` is part of the path, as the attach reads it, and starts no query.
 */
function filesPath(url: string): string {
   return canonicalUrl(
      url
         .replace(/[%?#]/g, encodeURIComponent)
         .replace(
            /^(abfss?:\/\/)([^/@]+)@([^/@]+)/i,
            (_whole, scheme: string, container: string, account: string) =>
               `${scheme}${account}/${container}`,
         ),
   ).replace(/\/+$/, "");
}

/**
 * An S3 endpoint as `host:port[/path]`: it may be set with or without its
 * scheme and its default port, and one without a scheme speaks TLS.
 */
function endpointSpelling(endpoint: string): string {
   const [, scheme, rest] = /^(https?:\/\/)?(.*)$/is.exec(endpoint)!;
   const [authority, ...path] = rest.replace(/[?#].*$/s, "").split("/");
   // Never a login, which an endpoint may not hold.
   const at = authority.replace(/^.*@/, "").toLowerCase();
   const port = scheme?.toLowerCase() === "http://" ? 80 : 443;
   return [/:\d+$/.test(at) ? at : `${at}:${port}`, ...path]
      .join("/")
      .replace(/\/+$/, "");
}

/**
 * Where a build wrote its files, as a digest it leaves in its commit: a later
 * bind finds out from it that the files are not where the destination now
 * points. The catalog that holds the commit is no part of it, so settings that
 * do not name the catalog have a digest too. With no files path set, the files
 * are at the path the catalog recorded: that is a place of its own here, so
 * setting the same path later reads as a move.
 */
export function buildPlaceDigest(destination: ApiConnection): string {
   const files = filesOf(destination);
   return digest([
      BUILD_PLACE_SCHEME,
      files.bucketUrl ?? null,
      files.endpoint ?? null,
      files.account ?? null,
   ]);
}

/**
 * Where `destination`'s tables are, as a digest: equal for the same
 * destination. Never the settings themselves, whose files path can hold a
 * signature or a login that no rule here knows. One whose place its settings do not tell is the same only as
 * itself, unedited, and in this process alone.
 */
export function placeOf(destination: ApiConnection): string {
   const place = destinationPlace(destination);
   return place
      ? digest([DESTINATION_PLACE_SCHEME, canonicalJson(place)])
      : digest(["destinationInProcess", thisProcess, destination]);
}

/** Whether {@link placeOf} answers the same for `destination` in another process. */
export const hasLastingPlace = (destination: ApiConnection): boolean =>
   destinationPlace(destination) !== undefined;

/**
 * Whether `a` and `b` are the same destination, so that an edit from one to
 * the other moves no table ({@link placeOf}).
 */
export function sameDestination(a: ApiConnection, b: ApiConnection): boolean {
   return placeOf(a) === placeOf(b);
}

/**
 * The server `destination`'s catalog is on, as `host:port`. It is no part of
 * {@link placeOf} where a files path is set: another server there holds the
 * same tables only if its commits are the same builds'.
 */
export function catalogServerOf(destination: ApiConnection): string {
   const server = lakeOf(destination)?.catalog?.postgresConnection;
   return `${server?.host ?? ""}:${server?.port ?? ""}`;
}
