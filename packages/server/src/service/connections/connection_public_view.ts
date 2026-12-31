import { components } from "../../api";
import { BadRequestError } from "../../errors";
import { withoutMissingMarks } from "../../storage/sealed_values";
import { canonicalJson, digest } from "../address/digest";
import {
   storedIdentity,
   UnknownConnectionKeys,
} from "../address/stored_identity";
import {
   postgresParametersWithoutSecrets,
   withoutSecrets,
} from "./secret_free_digest";

type ApiConnection = components["schemas"]["Connection"];
type ApiSync = components["schemas"]["Sync"];

/**
 * The public view of a connection config, which holds warehouse credentials.
 *
 * This is an ALLOWLIST, so it fails closed: a credential field a new connection
 * type adds is absent until someone deliberately publishes it, whereas a
 * denylist would ship it readable. Forgetting a non-secret field only means the
 * UI does not show it yet.
 *
 * The OpenAPI contract cannot supply this list: one `Connection` schema serves
 * both the write path, where a caller supplies `password`, and the read path,
 * where it must never come back.
 *
 * Secrets are OMITTED, never masked: a caller that round-trips what it reads
 * would store a placeholder as a real credential. `mergeConnectionUpdate`
 * covers the omission instead.
 */
interface PublicShape {
   readonly [field: string]: PublicField;
}

type PublicField =
   | "scalar"
   | "any"
   | { readonly kind: "array"; readonly shape: PublicShape }
   | PublicShape;

const listOf = (shape: PublicShape): PublicField => ({ kind: "array", shape });

const CONNECTION_ATTRIBUTES: PublicShape = {
   dialectName: "scalar",
   isPool: "scalar",
   canPersist: "scalar",
   canStream: "scalar",
};

// Per-type shapes. Credential fields are absent by omission, not by exclusion:
// postgres password/connectionString, bigquery serviceAccountKeyJson, snowflake
// password/privateKey/privateKeyPass, trino password/peakaKey, databricks
// token/oauthClientSecret, mysql password, sqlserver password/clientSecret, motherduck and
// publisher accessToken.
const POSTGRES: PublicShape = {
   host: "scalar",
   port: "scalar",
   databaseName: "scalar",
   userName: "scalar",
   sslmode: "scalar",
   statementTimeoutMilliseconds: "scalar",
};

const BIGQUERY: PublicShape = {
   defaultProjectId: "scalar",
   billingProjectId: "scalar",
   location: "scalar",
   // An email naming the account to impersonate, not a credential: the token
   // it stands for is minted at call time from the publisher's own ADC.
   impersonateServiceAccount: "scalar",
   maximumBytesBilled: "scalar",
   queryTimeoutMilliseconds: "scalar",
   dbmeta: "scalar",
};

const SNOWFLAKE: PublicShape = {
   account: "scalar",
   username: "scalar",
   warehouse: "scalar",
   database: "scalar",
   schema: "scalar",
   role: "scalar",
   responseTimeoutMilliseconds: "scalar",
};

const TRINO: PublicShape = {
   server: "scalar",
   port: "scalar",
   catalog: "scalar",
   schema: "scalar",
   user: "scalar",
};

const DATABRICKS: PublicShape = {
   host: "scalar",
   path: "scalar",
   oauthClientId: "scalar",
   defaultCatalog: "scalar",
   defaultSchema: "scalar",
   setupSQL: "scalar",
};

const MYSQL: PublicShape = {
   host: "scalar",
   port: "scalar",
   database: "scalar",
   user: "scalar",
};

const SQLSERVER: PublicShape = {
   server: "scalar",
   port: "scalar",
   database: "scalar",
   user: "scalar",
   authentication: "scalar",
   tenantId: "scalar",
   clientId: "scalar",
   encrypt: "scalar",
   trustServerCertificate: "scalar",
   hostNameInCertificate: "scalar",
   instanceName: "scalar",
};

const MOTHERDUCK: PublicShape = { database: "scalar" };

const PUBLISHER: PublicShape = { connectionUri: "scalar" };

// Object-store credentials. Key IDs are identifiers, not secrets, matching what
// `SECRET_FIELD_NAMES` in redaction.ts treats as safe to log; the paired secrets
// (secretAccessKey, sessionToken, secret) are omitted. provider and chain say
// HOW the credential is obtained (an enum and a list of provider names).
const S3: PublicShape = {
   provider: "scalar",
   chain: "scalar",
   region: "scalar",
   endpoint: "scalar",
   accessKeyId: "scalar",
};

const GCS: PublicShape = { keyId: "scalar" };

// sasUrl and clientSecret omitted; a SAS URL is a bearer credential in a URL.
const AZURE: PublicShape = {
   authType: "scalar",
   tenantId: "scalar",
   clientId: "scalar",
   accountName: "scalar",
   fileUrl: "scalar",
};

// A DuckLake catalog's Azure storage; clientSecret omitted.
const AZURE_STORAGE: PublicShape = {
   provider: "scalar",
   chain: "scalar",
   accountName: "scalar",
   tenantId: "scalar",
   clientId: "scalar",
};

// hostKey is the bastion's PUBLIC key, used to pin it; the client privateKey and
// its passphrase are omitted.
const SSH_PROXY: PublicShape = {
   host: "scalar",
   port: "scalar",
   username: "scalar",
   hostKey: "scalar",
};

const PROXY: PublicShape = { type: "scalar", ssh: SSH_PROXY };

const ATTACHED_DATABASE: PublicShape = {
   name: "scalar",
   type: "scalar",
   attributes: CONNECTION_ATTRIBUTES,
   bigqueryConnection: BIGQUERY,
   snowflakeConnection: SNOWFLAKE,
   postgresConnection: POSTGRES,
   gcsConnection: GCS,
   s3Connection: S3,
   azureConnection: AZURE,
};

const DUCKDB: PublicShape = {
   attachedDatabases: listOf(ATTACHED_DATABASE),
};

const DUCKLAKE: PublicShape = {
   storage: {
      bucketUrl: "scalar",
      s3Connection: S3,
      gcsConnection: GCS,
      azureConnection: AZURE_STORAGE,
   },
   catalog: {
      postgresConnection: POSTGRES,
      metadataSchema: "scalar",
   },
   readOnly: "scalar",
   destinationSchema: "scalar",
   readableSchemas: "any",
};

// `secrets` is omitted: a sync's credentials sit under keys its source
// chooses, so they are hidden as a whole.
const SYNC: PublicShape = {
   name: "scalar",
   source: "scalar",
   package: "scalar",
   // Documented as non-secret and round-tripped verbatim.
   settings: "any",
};

const SYNCS: PublicShape = { syncs: listOf(SYNC) };

const PUBLIC_CONNECTION: PublicShape = {
   resource: "scalar",
   name: "scalar",
   type: "scalar",
   managed: "scalar",
   fingerprint: "scalar",
   // Opaque and writer-owned, but it must be RETURNED: a writer compares the
   // reported tag against the one it would send, so a dropped tag reads as
   // divergence on every poll.
   configEtag: "scalar",
   targetTag: "scalar",
   sessionLimit: "scalar",
   queryPoolSize: "scalar",
   buildPoolSize: "scalar",
   pooler: "scalar",
   buildStatementTimeoutMs: "scalar",
   // Free-form property bags the contract documents as non-secret and
   // round-tripped verbatim, so they cannot be enumerated field by field.
   queryMetadata: "any",
   queryMetadataEnforced: "any",
   attributes: CONNECTION_ATTRIBUTES,
   proxy: PROXY,
   postgresConnection: POSTGRES,
   bigqueryConnection: BIGQUERY,
   snowflakeConnection: SNOWFLAKE,
   trinoConnection: TRINO,
   databricksConnection: DATABRICKS,
   mysqlConnection: MYSQL,
   sqlserverConnection: SQLSERVER,
   duckdbConnection: DUCKDB,
   motherduckConnection: MOTHERDUCK,
   ducklakeConnection: DUCKLAKE,
   publisherConnection: PUBLISHER,
};

/**
 * The allowlist keyed by the OpenAPI schema each shape mirrors. The spec holds
 * it against api-doc.yaml, so a field added to the contract must be classified
 * (here or in the spec's secret list) before the suite passes.
 */
export const PUBLIC_FIELDS_BY_SCHEMA: Readonly<
   Record<string, readonly string[]>
> = {
   Connection: Object.keys(PUBLIC_CONNECTION),
   PostgresConnection: Object.keys(POSTGRES),
   BigqueryConnection: Object.keys(BIGQUERY),
   SnowflakeConnection: Object.keys(SNOWFLAKE),
   TrinoConnection: Object.keys(TRINO),
   DatabricksConnection: Object.keys(DATABRICKS),
   MysqlConnection: Object.keys(MYSQL),
   SqlserverConnection: Object.keys(SQLSERVER),
   DuckdbConnection: Object.keys(DUCKDB),
   MotherDuckConnection: Object.keys(MOTHERDUCK),
   DucklakeConnection: Object.keys(DUCKLAKE),
   PublisherConnection: Object.keys(PUBLISHER),
   S3Connection: Object.keys(S3),
   GCSConnection: Object.keys(GCS),
   AzureConnection: Object.keys(AZURE),
   AzureStorageConnection: Object.keys(AZURE_STORAGE),
   SshProxyConfig: Object.keys(SSH_PROXY),
   AttachedDatabase: Object.keys(ATTACHED_DATABASE),
   ConnectionProxy: Object.keys(PROXY),
   ConnectionAttributes: Object.keys(CONNECTION_ATTRIBUTES),
   Sync: Object.keys(SYNC),
};

/**
 * The nested objects DucklakeConnection declares inline rather than as named
 * schemas, so the spec can hold them against the contract too. Keyed by the
 * dotted path under that schema.
 */
export const PUBLIC_FIELDS_BY_INLINE_PATH: Readonly<
   Record<string, readonly string[]>
> = {
   "DucklakeConnection.storage": Object.keys(DUCKLAKE.storage as PublicShape),
   "DucklakeConnection.catalog": Object.keys(DUCKLAKE.catalog as PublicShape),
};

/** Keys that address an object's prototype rather than its own fields. */
export const UNSAFE_KEYS: ReadonlySet<string> = new Set([
   "__proto__",
   "constructor",
   "prototype",
]);

function isPlainObject(value: unknown): value is Record<string, unknown> {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

function asArraySpec(
   spec: PublicField,
): { kind: "array"; shape: PublicShape } | undefined {
   if (typeof spec === "string") return undefined;
   const candidate = spec as { kind?: unknown; shape?: unknown };
   return candidate.kind === "array" && isPlainObject(candidate.shape)
      ? (spec as { kind: "array"; shape: PublicShape })
      : undefined;
}

function projectField(value: unknown, spec: PublicField): unknown {
   if (spec === "any") return value;
   if (spec === "scalar") {
      // A field declared scalar that arrives as an object or array is dropped
      // rather than emitted: its actual shape is unreviewed, so it may carry
      // credentials in fields nobody has looked at.
      return typeof value === "object" && value !== null ? undefined : value;
   }
   const array = asArraySpec(spec);
   if (array) {
      if (!Array.isArray(value)) return undefined;
      return value.map((item) => projectShape(item, array.shape) ?? {});
   }
   return projectShape(value, spec as PublicShape);
}

function projectShape(
   value: unknown,
   shape: PublicShape,
): Record<string, unknown> | undefined {
   if (!isPlainObject(value)) return undefined;
   const out: Record<string, unknown> = {};
   for (const [field, spec] of Object.entries(shape)) {
      if (!Object.hasOwn(value, field)) continue;
      const projected = projectField(value[field], spec);
      if (projected !== undefined) out[field] = projected;
   }
   return out;
}

/**
 * A copy without `withheldFields`. Tolerates a null or non-object input,
 * because a stored config can be absent.
 */
function withoutWithheldFields(value: unknown): Record<string, unknown> {
   if (!isPlainObject(value)) return {};
   const copy = { ...value };
   delete copy["withheldFields"];
   return copy;
}

/**
 * Dotted paths of the withheld leaves, flattened out of `hiddenFields`. Names
 * only: this is what lets a client tell a credential that is set from one that
 * is absent, without being able to read either.
 */
function flattenWithheld(
   hidden: Record<string, unknown>,
   prefix: string,
   out: string[],
): void {
   for (const [key, value] of Object.entries(hidden)) {
      const path = prefix ? `${prefix}.${key}` : key;
      if (Array.isArray(value)) {
         for (const item of value) {
            if (!isPlainObject(item)) continue;
            // `name` is the identity marker hiddenFields carries for matching,
            // not a withheld field, so it labels the path instead of appearing
            // in it.
            const { name, ...rest } = item;
            const label = typeof name === "string" ? `${path}.${name}` : path;
            flattenWithheld(rest, label, out);
         }
      } else if (isPlainObject(value)) {
         flattenWithheld(value, path, out);
      } else if (value !== undefined && value !== null && value !== "") {
         out.push(path);
      }
   }
}

/**
 * The connection as the API is allowed to return it. Credentials are absent,
 * not masked, and `withheldFields` names the ones that are set.
 */
export function toPublicConnection(connection: ApiConnection): ApiConnection {
   // Server-computed, so a stored copy of it (from a client that sent one) is
   // dropped rather than trusted or reported as withheld.
   const stored = withoutWithheldFields(connection);
   const view = (projectShape(stored, PUBLIC_CONNECTION) ?? {}) as Record<
      string,
      unknown
   >;
   const withheld: string[] = [];
   flattenWithheld(hiddenFields(stored, PUBLIC_CONNECTION) ?? {}, "", withheld);
   if (withheld.length > 0) view.withheldFields = withheld.sort();
   return view as ApiConnection;
}

/** The sync as the API is allowed to return it: no `secrets`, and `withheldFields` names the set ones. */
export function toPublicSync(sync: ApiSync): ApiSync {
   const stored = withoutWithheldFields(sync);
   const view = (projectShape(stored, SYNC) ?? {}) as Record<string, unknown>;
   const withheld: string[] = [];
   flattenWithheld(hiddenFields(stored, SYNC) ?? {}, "", withheld);
   if (withheld.length > 0) view.withheldFields = withheld.sort();
   return view as ApiSync;
}

export function toPublicConnections(
   connections: readonly ApiConnection[] | undefined,
): ApiConnection[] {
   return Array.isArray(connections) ? connections.map(toPublicConnection) : [];
}

/**
 * The fields of `value` that `toPublicConnection` would NOT return, as a sparse
 * object. Derived from the same shape as the projection so the two cannot
 * drift: what the API hides is exactly what an update preserves.
 */
function hiddenFields(
   value: unknown,
   shape: PublicShape,
): Record<string, unknown> | undefined {
   if (!isPlainObject(value)) return undefined;
   const hidden: Record<string, unknown> = {};
   for (const [field, fieldValue] of Object.entries(value)) {
      if (UNSAFE_KEYS.has(field)) continue;
      // Own-property lookup, not `shape[field]`: a `__proto__` or
      // `constructor` key in a POSTed config would otherwise resolve to
      // Object.prototype (and one level deeper to null, which throws), failing
      // every connection read.
      const spec: PublicField | undefined = Object.hasOwn(shape, field)
         ? shape[field]
         : undefined;
      if (spec === undefined || spec === null) {
         // Unlisted: the projection drops it whole, so it is hidden whole.
         hidden[field] = fieldValue;
         continue;
      }
      if (spec === "any") continue;
      if (spec === "scalar") {
         // Mirrors projectField: a declared-scalar field holding an object is
         // dropped from the response, so it counts as hidden.
         if (typeof fieldValue === "object" && fieldValue !== null) {
            hidden[field] = fieldValue;
         }
         continue;
      }
      const array = asArraySpec(spec);
      if (array) {
         if (!Array.isArray(fieldValue)) {
            hidden[field] = fieldValue;
            continue;
         }
         const items = fieldValue.map((item) => {
            const itemHidden = hiddenFields(item, array.shape) ?? {};
            if (Object.keys(itemHidden).length === 0) return {};
            // Carry the entry's name so reinstate matches by identity rather
            // than by position. The name is public and already in the patch;
            // it is here only to identify which entry these secrets belong to.
            return isNamed(item)
               ? { name: item.name, ...itemHidden }
               : itemHidden;
         });
         if (items.some((item) => Object.keys(item).length > 0)) {
            hidden[field] = items;
         }
         continue;
      }
      const nested = hiddenFields(fieldValue, spec as PublicShape);
      if (nested && Object.keys(nested).length > 0) hidden[field] = nested;
   }
   return hidden;
}

function isNamed(value: unknown): value is { name: string } {
   return isPlainObject(value) && typeof value["name"] === "string";
}

/**
 * Credential slots that are alternatives to one another, and how a caller
 * selects one.
 *
 * This exists because the connect path picks by PRESENCE, not by what the
 * caller most recently meant: `buildPostgresConnectionString` returns
 * `connectionString` if set, a Snowflake connection uses key-pair auth if a
 * private key is set, `hasS3` wins over GCS, and Trino's `peakaKey` short
 * circuits before `password` is even read. Carrying a remnant of the old method
 * forward would silently beat the method just configured, and the caller cannot
 * clear what it cannot see.
 *
 * `selects` is deliberately narrow: only a non-empty CREDENTIAL the caller
 * supplied selects a slot. An empty string is an untouched form box, not a
 * choice; treating it as one would destroy a stored credential the form cannot
 * display. And a non-secret field is echoed back by any client that resubmits
 * what it read, so it says nothing about intent: `oauthClientId` would keep the
 * Databricks OAuth slot permanently selected.
 *
 * `fields` is what gets dropped when a sibling slot is selected. Only hidden
 * fields can be dropped, so listing a public field here would be a no-op.
 */
interface CredentialSlot {
   readonly selects: readonly string[];
   readonly fields: readonly string[];
}

const EXCLUSIVE_SLOTS: readonly (readonly CredentialSlot[])[] = [
   // Postgres: a connection string describes the whole connection.
   [
      { selects: ["connectionString"], fields: ["connectionString"] },
      { selects: ["password"], fields: ["password"] },
   ],
   // Snowflake: key-pair auth versus password.
   [
      { selects: ["privateKey"], fields: ["privateKey", "privateKeyPass"] },
      { selects: ["password"], fields: ["password"] },
   ],
   // Trino: peakaKey short circuits and password is never passed.
   [
      { selects: ["peakaKey"], fields: ["peakaKey"] },
      { selects: ["password"], fields: ["password"] },
   ],
   // Object store for DuckLake storage and DuckDB attached databases. Selected
   // by the nested credential, not the sub-object: sub-objects come back on
   // every read (region/endpoint/accessKeyId), so selecting on presence would
   // keep two slots selected for any client that round-trips a read.
   [
      {
         selects: ["s3Connection.secretAccessKey"],
         fields: ["s3Connection"],
      },
      { selects: ["gcsConnection.secret"], fields: ["gcsConnection"] },
      {
         selects: ["azureConnection.sasUrl", "azureConnection.clientSecret"],
         fields: ["azureConnection"],
      },
   ],
   // SQL Server: a SQL login versus a Microsoft Entra service principal. The
   // connector reads only the fields of the selected authentication, so the
   // other method's secret would sit stored with nothing using it. Selected by
   // the secret only; tenantId and clientId are public and come back on reads.
   [
      { selects: ["clientSecret"], fields: ["clientSecret"] },
      { selects: ["password"], fields: ["password"] },
   ],
   // Databricks: the driver prefers OAuth over a PAT, so a stale OAuth secret
   // would keep authenticating as the old app. Selected by the secret only,
   // never by oauthClientId, which is public and comes back on every write.
   [
      { selects: ["token"], fields: ["token"] },
      {
         selects: ["oauthClientSecret"],
         fields: ["oauthClientId", "oauthClientSecret"],
      },
   ],
];

/** A value the caller actually supplied, as opposed to an untouched blank. */
function isSupplied(value: unknown): boolean {
   if (value === undefined || value === null || value === "") return false;
   if (isPlainObject(value)) return Object.keys(value).length > 0;
   return true;
}

/**
 * Whether the patch supplies a value at `path`, which is either a field name or
 * one dotted level into a sub-object.
 */
function suppliedAt(patch: Record<string, unknown>, path: string): boolean {
   const dot = path.indexOf(".");
   if (dot === -1) {
      return Object.hasOwn(patch, path) && isSupplied(patch[path]);
   }
   const parent = patch[path.slice(0, dot)];
   if (!isPlainObject(parent)) return false;
   const leaf = path.slice(dot + 1);
   return Object.hasOwn(parent, leaf) && isSupplied(parent[leaf]);
}

/**
 * Hidden field names to leave behind, because the patch selected a sibling
 * slot. Only when exactly one slot is selected: selecting several is explicit
 * enough to take at face value, and selecting none is a plain omission.
 */
function exclusionsFor(
   patch: Record<string, unknown>,
   exclusive: readonly (readonly CredentialSlot[])[],
): ReadonlySet<string> {
   const skip = new Set<string>();
   for (const slots of exclusive) {
      // Which sub-object the patch actually SENT, for the group whose slots
      // are sub-objects. The credential alone is not enough there: switching
      // store with the secret box blank sends `gcsConnection: {keyId}`, which
      // selects nothing, so the stale S3 secret would be reinstated, and
      // `hasS3` beats GCS at connect time, authenticating against the store
      // the operator just moved off. This is the documented editor flow.
      //
      // Only when exactly one is declared: a round-tripped read carries both,
      // so that falls through to the credential check. Flat groups have
      // scalar fields, so nothing is declared.
      const declared = slots.filter((slot) =>
         slot.fields.some((field) => isPlainObject(patch[field])),
      );
      const selected =
         declared.length === 1
            ? declared
            : slots.filter((slot) =>
                 slot.selects.some((path) => suppliedAt(patch, path)),
              );
      if (selected.length !== 1) continue;
      for (const slot of slots) {
         if (slot === selected[0]) continue;
         for (const field of slot.fields) skip.add(field);
      }
   }
   return skip;
}

/**
 * Graft `hidden` back onto `patch` wherever the patch did not speak for itself.
 * A value the patch supplies always wins, including an explicit empty string,
 * which is how a caller clears a credential.
 */
function reinstate(
   patch: unknown,
   hidden: unknown,
   exclusive: readonly (readonly CredentialSlot[])[],
): unknown {
   if (!isPlainObject(hidden)) return patch;
   // An explicit null is a replacement, not an omission, so it clears the
   // sub-object and everything hidden inside it. `{}` keeps them: it is what a
   // caller sends when it has nothing to say, and erring toward keeping a
   // credential beats erring toward destroying one.
   if (patch === null) return null;
   // A scalar where the stored value was an object is malformed, but a
   // supplied value still wins; validation downstream rejects it.
   if (!isPlainObject(patch)) return patch;
   const skip = exclusionsFor(patch, exclusive);
   const out: Record<string, unknown> = { ...patch };
   for (const [field, hiddenValue] of Object.entries(hidden)) {
      // Never write a key that would re-parent the object being built rather
      // than adding a field to it.
      if (UNSAFE_KEYS.has(field)) continue;
      if (skip.has(field)) continue;
      if (!Object.hasOwn(patch, field)) {
         out[field] = hiddenValue;
         continue;
      }
      const patchValue = patch[field];
      if (Array.isArray(hiddenValue) && Array.isArray(patchValue)) {
         // Match array entries by name rather than by index: a caller may
         // reorder, add, or drop attached databases. An entry we cannot
         // identify keeps only what the patch sent, because grafting a
         // credential onto the wrong database is worse than making the caller
         // resend it.
         out[field] = patchValue.map((item) => {
            if (!isNamed(item)) return item;
            const match = hiddenValue.find(
               (candidate) =>
                  isNamed(candidate) && candidate.name === item.name,
            );
            return match ? reinstate(item, match, exclusive) : item;
         });
         continue;
      }
      out[field] = reinstate(patchValue, hiddenValue, exclusive);
   }
   return out;
}

/**
 * Merge a connection update over its stored config.
 *
 * The response path omits credentials, so a caller cannot echo back what it
 * never received. Without this, an update that legitimately sends only the
 * fields it can see would replace the sub-object holding the credential and
 * destroy it. Every field the API hides is carried forward unless the update
 * names it explicitly, which keeps "absent means unchanged" true for exactly
 * the fields a caller cannot read.
 *
 * `targetTag` is carried forward too, unless the update moves the connection to
 * another database ({@link movedConnectionNames}).
 */
export function mergeConnectionUpdate(
   stored: ApiConnection,
   patch: Partial<ApiConnection>,
): ApiConnection {
   // Read-only and server-computed, so it is not part of what gets stored.
   const incoming = withoutWithheldFields(patch);
   const current = withoutWithheldFields(
      withoutMissingMarks((stored ?? {}) as Record<string, unknown>, incoming),
   );
   const merged = mergeOverShape(
      current,
      incoming,
      PUBLIC_CONNECTION,
      EXCLUSIVE_SLOTS,
   );
   // Except configEtag: it describes the config the writer that set it sent.
   // An update without a tag has replaced that config, so carrying the old tag
   // forward would vouch for a config nobody has seen. Dropping it also keeps a
   // writer that stops sending tags (e.g. a downgraded one) convergent;
   // inherited, the stale tag would make it re-push on every poll forever.
   //
   // A null or non-object patch is not a write of anything, so it clears nothing.
   if (isPlainObject(patch) && !Object.hasOwn(patch, "configEtag")) {
      delete merged["configEtag"];
   }
   refuseDroppedServicePrincipal(current, incoming, merged);
   // A targetTag names the database that the connection pointed at when the tag was
   // sent, so an update that moves the connection without one leaves it not known.
   if (
      merged["targetTag"] &&
      !Object.hasOwn(incoming, "targetTag") &&
      isMoved(stored, merged)
   ) {
      delete merged["targetTag"];
   }
   return merged as ApiConnection;
}

/** Whether `after`, an update of `before`, points at another database ({@link movedConnectionNames}). */
function isMoved(before: ApiConnection, after: ApiConnection): boolean {
   const named = (config: ApiConnection) => [{ ...config, name: "updated" }];
   return movedConnectionNames(named(before), named(after)).size > 0;
}

/**
 * The connections an edit changed so that a stored table's address on them
 * moves: added, removed, or with another stored identity (its host, database,
 * project or an attached database's name, say). A rotated credential, a
 * changed user, timeout, `fingerprint` or `targetTag`, and an edit to
 * `setupSQL` alone
 * move nothing.
 */
export function movedConnectionNames(
   before: readonly ApiConnection[],
   after: readonly ApiConnection[],
): Set<string> {
   const identities = (list: readonly ApiConnection[]) =>
      new Map(list.map((c) => [c.name ?? "", comparedIdentity(c)]));
   const previous = identities(before);
   const next = identities(after);
   const moved = new Set<string>();
   for (const name of new Set([...previous.keys(), ...next.keys()])) {
      if (name && previous.get(name) !== next.get(name)) moved.add(name);
   }
   return moved;
}

/** Nothing to say here: the load logs a key it does not know. */
const quietUnknownKeys = new UnknownConnectionKeys(() => undefined);

/**
 * `config`'s stored identity (address/stored_identity.ts), to compare with
 * another's. One with none of its own is addressed by its driver's digest,
 * which only a constructed connection gives, so it is compared by what its
 * configuration says instead: its identity without `setupSQL`, else what the
 * API shows of it and the connection string no target could be read from.
 */
function comparedIdentity(config: ApiConnection): string {
   const {
      fingerprint: _f,
      targetTag: _t,
      ...shown
   } = toPublicConnection(config);
   const withoutSetup = {
      ...config,
      ...(config.duckdbConnection
         ? {
              duckdbConnection: {
                 ...config.duckdbConnection,
                 setupSQL: undefined,
              },
           }
         : {}),
      ...(config.databricksConnection
         ? {
              databricksConnection: {
                 ...config.databricksConnection,
                 setupSQL: undefined,
              },
           }
         : {}),
   };
   const located = storedIdentity(config, {
      unknownKeys: quietUnknownKeys,
      driverDigest: () =>
         storedIdentity(withoutSetup, {
            unknownKeys: quietUnknownKeys,
            driverDigest: () =>
               canonicalJson([
                  { ...shown, withheldFields: undefined },
                  config.postgresConnection?.connectionString ?? null,
               ]),
         }),
   });
   return canonicalJson([config.type ?? null, located]);
}

/**
 * Equal while `config` has the same settings, for the store. A password, a key, a token
 * and `setupSQL` are in no digest, so an edit of one alone is not seen.
 */
export function settingsDigest(config: ApiConnection): string {
   const {
      targetTag: _t,
      configEtag: _e,
      withheldFields: _w,
      ...shown
   } = toPublicConnection(config);
   const { postgresConnection } = config;
   const connectionString = postgresConnection?.connectionString;
   return digest([
      "connectionSettings",
      canonicalJson(shown),
      comparedIdentity(
         connectionString
            ? {
                 ...config,
                 postgresConnection: {
                    ...postgresConnection,
                    connectionString: withoutSecrets(
                       postgresParametersWithoutSecrets(connectionString),
                    ),
                 },
              }
            : config,
      ),
   ]);
}

// Each entry keeps the `secrets` it sends none of; no exclusive slots, since a sync secret named `password` selects nothing.
export function mergeSyncs(
   stored: readonly ApiSync[],
   incoming: readonly ApiSync[],
): ApiSync[] {
   const merged = mergeOverShape(
      { syncs: stored },
      { syncs: incoming },
      SYNCS,
      [],
   );
   return merged["syncs"] as ApiSync[];
}

/** An entry that is exactly `{name}` keeps the stored connection or sync whole, `configEtag` included. */
export function isBareEntry(entry: Record<string, unknown>): boolean {
   return Object.keys(entry).length === 1 && typeof entry["name"] === "string";
}

// The shallow spread cannot reach a credential nested inside an object `incoming` replaced, so what `shape` hides is grafted back.
function mergeOverShape(
   current: Record<string, unknown>,
   incoming: Record<string, unknown>,
   shape: PublicShape,
   exclusive: readonly (readonly CredentialSlot[])[],
): Record<string, unknown> {
   const shallow = { ...current, ...incoming };
   const hidden = hiddenFields(current, shape);
   return !hidden || Object.keys(hidden).length === 0
      ? shallow
      : (reinstate(shallow, hidden, exclusive) as Record<string, unknown>);
}

const SERVICE_PRINCIPAL = "azure-service-principal";

/**
 * Refuse an update that would silently turn a SQL Server service principal
 * connection into a SQL login.
 *
 * `authentication`, `tenantId` and `clientId` are public, so `reinstate` does
 * not carry them forward: a client that resends `sqlserverConnection` with only
 * the fields it renders (the Console's edit form did) leaves `authentication`
 * unset, which means `sql`, while the hidden `clientSecret` is kept. The result
 * is a SQL login with a stale secret and, usually, no password.
 *
 * Refused rather than carried forward because the patch's intent is ambiguous:
 * an update that sends `user` and `password` with no `authentication` may be a
 * switch to a SQL login, and carrying the service principal forward would then
 * refuse it as missing a secret the caller just meant to drop. Naming
 * `authentication` in the update, either method, is what lets it through.
 */
function refuseDroppedServicePrincipal(
   stored: Record<string, unknown>,
   patch: Record<string, unknown>,
   merged: Record<string, unknown>,
): void {
   const storedSql = stored["sqlserverConnection"];
   if (
      !isPlainObject(storedSql) ||
      storedSql["authentication"] !== SERVICE_PRINCIPAL
   ) {
      return;
   }
   const mergedSql = merged["sqlserverConnection"];
   // A type change, or a sub-object cleared outright, is left to the
   // connection's own validation.
   if (merged["type"] !== "sqlserver" || !isPlainObject(mergedSql)) return;
   if (mergedSql["authentication"] === SERVICE_PRINCIPAL) return;
   const patchSql = patch["sqlserverConnection"];
   if (isPlainObject(patchSql) && isSupplied(patchSql["authentication"])) {
      return;
   }
   const name = typeof stored["name"] === "string" ? stored["name"] : "";
   throw new BadRequestError(
      `Connection '${name}' signs in with a Microsoft Entra service principal ` +
         `(sqlserverConnection.authentication "${SERVICE_PRINCIPAL}"), but this ` +
         `update's sqlserverConnection leaves authentication out, which would ` +
         `make it a SQL login. To keep the service principal, send ` +
         `authentication "${SERVICE_PRINCIPAL}" with tenantId and clientId ` +
         `(clientSecret may be omitted to keep the stored one). To switch to a ` +
         `SQL login, send authentication "sql" with user and password.`,
   );
}
