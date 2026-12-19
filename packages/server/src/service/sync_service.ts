// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../api";
import { BadRequestError, SyncInvalidError } from "../errors";
import { assertSafePackageName } from "../path_safety";
import { logger } from "../logger";
import {
   containsSecretName,
   isSecretFieldName,
   normalizeSettingKey,
   redactSecrets,
} from "../redaction";
import { settings } from "../settings";
import type {
   ResourceRepository,
   SyncInput,
   SyncRecord,
} from "../storage/DatabaseInterface";
import {
   isBareEntry,
   mergeSyncs,
   toPublicSync,
   UNSAFE_KEYS,
} from "./connection_public_view";
import { RESERVED_DUCKDB_CATALOG_NAMES } from "./reserved_catalog_names";
import { SYNC_NAME, SYNC_SOURCE_BUILTIN, SYNC_SOURCE_FILE } from "./sync_names";

type ApiSync = components["schemas"]["Sync"];

/** A dlt source with its settings and write-only secrets, in the environment that holds it. */
export interface Sync {
   name: string;
   source: string;
   /** The package that owns the sync; nothing reads it yet. */
   package: string;
   settings: Record<string, unknown>;
   secrets: Record<string, string>;
}

/** A sync's name is its lake schema, so the catalog names DuckDB keeps are out, and the two schemas Publisher writes beside it. */
export const RESERVED_SYNC_NAMES: ReadonlySet<string> = new Set([
   ...RESERVED_DUCKDB_CATALOG_NAMES,
   "materialized",
   "staging",
]);

/** The fewest characters of one secret: a shorter value is in too much data for the host to tell an event holding it. */
const MIN_SECRET_CHARS = 8;

/** The most bytes of one secret: Linux caps one environment string at 128 KiB, `DLT_SECRET_<n>=` and the NUL included. */
const MAX_SECRET_BYTES = 128 * 1024 - 64;

/** The most bytes of a sync's secrets together, well under the child's argument and environment limit. */
const MAX_SECRETS_BYTES = 1024 * 1024;

// `withheldFields` comes back on a read, so a read sent back is accepted and it is ignored.
const SYNC_FIELDS = new Set([
   "name",
   "source",
   "package",
   "settings",
   "secrets",
]);
const READ_ONLY_FIELDS = ["withheldFields"];

function isPlainObject(value: unknown): value is Record<string, unknown> {
   return typeof value === "object" && value !== null && !Array.isArray(value);
}

function assertSyncName(name: unknown): string {
   if (typeof name !== "string" || !SYNC_NAME.test(name)) {
      throw new SyncInvalidError(
         `A sync has the name ${JSON.stringify(name)}, which breaks the rule for a sync name: lowercase letters, digits and underscores, starting with a letter, at most 63 characters (${SYNC_NAME.source}).`,
         { ...(typeof name === "string" ? { sync: name } : {}), field: "name" },
      );
   }
   if (RESERVED_SYNC_NAMES.has(name)) {
      throw new SyncInvalidError(
         `Sync name "${name}" is reserved (${[...RESERVED_SYNC_NAMES].join(", ")}). Choose another.`,
         { sync: name, field: "name" },
      );
   }
   return name;
}

/** A built-in, or a file in `sync.sourcesDir` named without a path: refused on a live write without the setting, warned at boot or reload. */
function assertSyncSource(source: string, name: string, request: boolean) {
   if (SYNC_SOURCE_BUILTIN.test(source)) return;
   if (!SYNC_SOURCE_FILE.test(source)) {
      throw new SyncInvalidError(
         `Sync "${name}": \`source\` ${JSON.stringify(source)} must be \`builtin:<name>\` or \`<name>.py:<function>\`, with no path (${SYNC_SOURCE_BUILTIN.source} or ${SYNC_SOURCE_FILE.source}).`,
         { sync: name, field: "source" },
      );
   }
   if (settings.get("sync.sourcesDir")) return;
   const message = `Sync "${name}": \`source\` ${JSON.stringify(source)} names a file, and this server has no \`sync.sourcesDir\` (PUBLISHER_SYNC_SOURCES_DIR, --sync-sources-dir) to read one from.`;
   if (request) {
      throw new SyncInvalidError(`${message} Use \`builtin:<name>\`.`, {
         sync: name,
         field: "source",
      });
   }
   logger.warn(`${message} A run of this sync will fail.`);
}

/** Refuses a connection or storage destination that carries `syncs`: they belong to the environment, and a list stored in an entry's config would keep its secrets there. */
export function refuseNestedSyncs(
   kind: "Connection" | "Storage destination",
   entries: readonly { name?: string; syncs?: unknown }[] | undefined,
): void {
   // A value that is not a list is a shape error for the code that owns the field.
   if (!Array.isArray(entries)) return;
   for (const entry of entries) {
      if (entry?.syncs !== undefined) {
         throw new BadRequestError(
            `${kind} "${entry.name ?? ""}" has a \`syncs\` list, and ${kind === "Connection" ? "a connection" : "a storage destination"} holds none. Put the syncs in the environment's own \`syncs\`, beside \`connections\`.`,
         );
      }
   }
}

/** The keys of a name/value object (`{name: "X-Api-Key", value: …}`) that say what its value is, and the keys that hold that value, as {@link normalizeSettingKey} writes them. */
const NAMING_KEYS: ReadonlySet<string> = new Set([
   "name",
   "key",
   "header",
   "headername",
   "param",
]);
const VALUE_KEYS: ReadonlySet<string> = new Set([
   "value",
   "headervalue",
   "val",
]);

/** The slots of `value`'s entries that sit under a credential's name given beside them: an object's value next to a naming key, or the second of a `[name, value]` pair. */
function slotsNamedByCredential(
   value: unknown,
   inList: boolean,
   parentKey: string,
): readonly (string | number)[] {
   if (Array.isArray(value)) {
      // A bare two-item list is usually two names (`["password_hash", "email"]`); a list item, a hyphenated header name or a header key holding a credential's exact name is a pair.
      return value.length === 2 &&
         typeof value[0] === "string" &&
         (inList ||
            value[0].includes("-") ||
            (/headers?$/.test(parentKey) &&
               isSecretFieldName(normalizeSettingKey(value[0])))) &&
         holdsCredentialKey(value[0])
         ? [1]
         : [];
   }
   if (!isPlainObject(value)) return [];
   const keys = Object.keys(value);
   return keys.some(
      (k) =>
         NAMING_KEYS.has(normalizeSettingKey(k)) &&
         typeof value[k] === "string" &&
         holdsCredentialKey(value[k]),
   )
      ? keys.filter((k) => VALUE_KEYS.has(normalizeSettingKey(k)))
      : [];
}

/**
 * The path, through objects and arrays at any depth, of the first `settings` entry that `matches` its key (undefined in an array),
 * value and whether a key above it, or a name beside it (a header's), contains a secret's name.
 */
function findInSettings(
   value: unknown,
   matches: (
      key: string | undefined,
      inner: unknown,
      below: boolean,
   ) => boolean,
   path = "",
   below = false,
   inList = false,
   parentKey = "",
): string | undefined {
   const slotsBelow = slotsNamedByCredential(value, inList, parentKey);
   const entries = Array.isArray(value)
      ? value.map((inner, i) => [`${path}[${i}]`, undefined, inner, i] as const)
      : isPlainObject(value)
        ? Object.entries(value).map(
             ([key, inner]) =>
                [path ? `${path}.${key}` : key, key, inner, key] as const,
          )
        : [];
   for (const [at, key, inner, slot] of entries) {
      const under = below || slotsBelow.includes(slot);
      if (matches(key, inner, under)) return at;
      const found = findInSettings(
         inner,
         matches,
         at,
         // A dlt `columns` hint is keyed by column name, which is data and not a setting's name.
         under || (parentKey !== "columns" && holdsCredentialKey(key)),
         Array.isArray(value),
         key === undefined ? "" : normalizeSettingKey(key),
      );
      if (found !== undefined) return found;
   }
   return undefined;
}

/** `user:password@host`, which `new URL` reads as scheme `user:`, so its userinfo goes unseen; `mailto:`, a drive-letter path and an image digest (`postgres:16@sha256:…`) are not one. */
const SCHEMELESS_USERINFO =
   /^(?!mailto:|[a-z]:[\\/])[^\s/@:]+:[^\s@]+@(?!sha\d+:)\S/i;

/** A scheme and `://`, which the URL parse reads whole. */
const URL_SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i;

/** Whether `value` is a URL that carries a query string, userinfo or a fragment, any of which can carry a credential. */
function isUrlWithCredential(value: string): boolean {
   const trimmed = value.trim();
   if (!URL_SCHEME.test(trimmed) && SCHEMELESS_USERINFO.test(trimmed)) {
      return true;
   }
   try {
      const url = new URL(value);
      return (
         url.search !== "" ||
         url.username !== "" ||
         url.password !== "" ||
         url.hash !== ""
      );
   } catch {
      return false;
   }
}

/**
 * Keys that contain a secret's name and are known to hold something harmless, as
 * {@link normalizeSettingKey} writes them. Exact and narrow on purpose: a key not
 * listed here that contains a secret's name is refused, whatever string it holds,
 * since a missed credential is read back by anyone who can read the environment.
 */
const HARMLESS_KEYS: ReadonlySet<string> = new Set([
   // A flag, in the name of which "pass" is "bypass".
   "bypasscache",
   // The scheme of a token, `bearer`, not the token.
   "tokentype",
   // A count of tokens, as a string.
   "maxtokens",
   // The name of a tokenizer, `bpe`.
   "tokenizer",
   // SASL's mechanism name, `PLAIN`.
   "saslmechanism",
   // confluent-kafka's plural.
   "saslmechanisms",
   // Where a cookie applies, not its value.
   "cookiedomain",
   "cookiepath",
   // A direction, which holds "pass" in "compass".
   "compassmode",
   // Flags and modes, in the name of which "pass" is "bypass" or "passenger".
   "bypassssl",
   "passengertype",
   // Where a credential is carried or what kind it is, not the credential.
   "cookiename",
   "tokenlocation",
   "apikeylocation",
   "apikeyin",
   "credentialtype",
   "authorizationtype",
   "privatekeyformat",
]);

/** Keys that name a token but hold an OAuth endpoint: harmless only as an http(s) URL, whose query or userinfo the URL check still refuses. */
const ENDPOINT_KEYS: ReadonlySet<string> = new Set([
   "tokenurl",
   "accesstokenurl",
]);

const isHarmlessString = (key: string, value: string) =>
   HARMLESS_KEYS.has(key) ||
   (ENDPOINT_KEYS.has(key) && /^https?:\/\//i.test(value.trim()));

/** Whether a settings key contains a secret's name and is not listed as harmless. */
const holdsCredentialKey = (key: string | undefined) =>
   key !== undefined &&
   containsSecretName(key) &&
   !HARMLESS_KEYS.has(normalizeSettingKey(key));

// Any value under a secret's name is refused, and so is any string, of any length, under a key that contains one (`stripe_api_key`, `dbpassword`, `sas_url`) or anywhere below such a key, unless the string's own key is listed as harmless; a number or a flag (`bypass_cache: true`) is not a credential.
const namesCredential = (
   key: string | undefined,
   inner: unknown,
   below: boolean,
) =>
   (key !== undefined && isSecretFieldName(normalizeSettingKey(key))) ||
   (typeof inner === "string" &&
      (below || (key !== undefined && containsSecretName(key))) &&
      !(
         key !== undefined && isHarmlessString(normalizeSettingKey(key), inner)
      ));
const isCredentialUrl = (_key: string | undefined, inner: unknown) =>
   typeof inner === "string" && isUrlWithCredential(inner);
// An Authorization value (`Basic dXNlcjpwdw==`), which redaction masks only after the header's name.
const AUTH_SCHEME_VALUE = /^(?:basic|bearer|digest|token)\s+(\S{8,})$/i;
// A token has a digit, a symbol or a capital after its first letter; plain words (`Basic annually`) have none.
const TOKEN_SHAPE = /[0-9+/=._~-]|\S[A-Z]/;
const isAuthSchemeValue = (value: string) => {
   const credential = AUTH_SCHEME_VALUE.exec(value.trim())?.[1];
   return credential !== undefined && TOKEN_SHAPE.test(credential);
};
// The operator audience, which leaves a storage location alone.
const isCredentialShaped = (_key: string | undefined, inner: unknown) =>
   typeof inner === "string" &&
   (redactSecrets(inner, "operator") !== inner || isAuthSchemeValue(inner));

// Entries come back as sent, so a merge can tell an omitted `secrets` from an empty one; no message quotes a secret, its key or a settings value.
export function parseSyncs(raw: unknown, request: boolean): ApiSync[] {
   if (!Array.isArray(raw)) {
      throw new SyncInvalidError(
         "The `syncs` of an environment must be a list.",
         { field: "syncs" },
      );
   }
   const seen = new Set<string>();
   return raw.map((entry: unknown) => {
      if (!isPlainObject(entry)) {
         throw new SyncInvalidError("Each sync must be an object.", {
            field: "syncs",
         });
      }
      const name = assertSyncName(entry["name"]);
      if (seen.has(name)) {
         throw new SyncInvalidError(`The sync "${name}" is listed twice.`, {
            sync: name,
            field: "name",
         });
      }
      seen.add(name);
      const unknown = Object.keys(entry).filter(
         (k) => !SYNC_FIELDS.has(k) && !READ_ONLY_FIELDS.includes(k),
      );
      if (unknown.length > 0) {
         throw new SyncInvalidError(
            `Sync "${name}" has ${unknown.length === 1 ? "a field" : "fields"} it does not define: ${unknown.map((k) => JSON.stringify(k)).join(", ")}.`,
            { sync: name, field: unknown[0] },
         );
      }
      const { source, package: owner, settings: syncSettings, secrets } = entry;
      // Left out, it is the stored sync's (resolveEntries); a sync that is new still needs one.
      if (owner !== undefined) {
         if (typeof owner !== "string" || owner.trim() === "") {
            throw new SyncInvalidError(
               `Sync "${name}": \`package\` must be the package that owns it.`,
               { sync: name, field: "package" },
            );
         }
         try {
            assertSafePackageName(owner);
         } catch (error) {
            throw new SyncInvalidError((error as Error).message, {
               sync: name,
               field: "package",
            });
         }
      }
      // Left out, it is the stored sync's (resolveEntries); a sync that is new still needs one.
      if (source !== undefined) {
         if (typeof source !== "string" || source.trim() === "") {
            throw new SyncInvalidError(
               `Sync "${name}": \`source\` must be the dlt source it reads.`,
               { sync: name, field: "source" },
            );
         }
         assertSyncSource(source, name, request);
      }
      // `null` unsets, as on a connection.
      if (
         syncSettings !== undefined &&
         syncSettings !== null &&
         !isPlainObject(syncSettings)
      ) {
         throw new SyncInvalidError(
            `Sync "${name}": \`settings\` must be an object.`,
            { sync: name, field: "settings" },
         );
      }
      const credential = findInSettings(syncSettings, namesCredential);
      if (credential !== undefined) {
         throw new SyncInvalidError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credential}" is treated as a credential. Put it in \`secrets\` if it is a credential; if the key is a harmless setting that is refused, file an issue so it can be allowed.`,
            { sync: name, field: `settings.${credential}` },
         );
      }
      const credentialUrl = findInSettings(syncSettings, isCredentialUrl);
      if (credentialUrl !== undefined) {
         throw new SyncInvalidError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credentialUrl}" is a URL with a query string, userinfo or fragment, which can carry a credential. Put it in \`secrets\`.`,
            { sync: name, field: `settings.${credentialUrl}` },
         );
      }
      const credentialValue = findInSettings(syncSettings, isCredentialShaped);
      if (credentialValue !== undefined) {
         throw new SyncInvalidError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credentialValue}" holds a value shaped like a credential. Put it in \`secrets\`.`,
            { sync: name, field: `settings.${credentialValue}` },
         );
      }
      if (secrets !== undefined && secrets !== null) {
         // The field is `secrets`, never the key of one.
         const secretsAt = { sync: name, field: "secrets" };
         if (
            !isPlainObject(secrets) ||
            Object.values(secrets).some(
               (value) => value !== null && typeof value !== "string",
            )
         ) {
            throw new SyncInvalidError(
               `Sync "${name}": \`secrets\` must be an object of strings.`,
               secretsAt,
            );
         }
         // The merge skips these keys and an assignment to `__proto__` is lost, so a secret under one would be dropped, not stored.
         if (Object.keys(secrets).some((key) => UNSAFE_KEYS.has(key))) {
            throw new SyncInvalidError(
               `Sync "${name}": a secret cannot be named ${[...UNSAFE_KEYS].join(", ")}, which address an object's prototype.`,
               secretsAt,
            );
         }
         // A value travels in the child's environment, which holds no NUL and a bounded size; the host refuses an event holding one, so it must be long enough to tell from the data it guards.
         if (
            Object.values(secrets).some(
               (value) =>
                  typeof value === "string" &&
                  value !== "" &&
                  value.length < MIN_SECRET_CHARS,
            )
         ) {
            throw new SyncInvalidError(
               `Sync "${name}": a sync secret must be at least ${MIN_SECRET_CHARS} characters; use the source's API token or a longer secret.`,
               secretsAt,
            );
         }
         if (
            Object.values(secrets).some(
               (value) =>
                  typeof value === "string" &&
                  (value.includes("\0") ||
                     Buffer.byteLength(value) > MAX_SECRET_BYTES),
            )
         ) {
            throw new SyncInvalidError(
               `Sync "${name}": a secret holds a NUL byte or is over 128 KiB less 64 bytes, which an environment variable cannot carry.`,
               secretsAt,
            );
         }
      }
      const { withheldFields: _w, ...written } = entry;
      return written as unknown as ApiSync;
   });
}

/** Fills what an entry omits from the stored sync of its name, as a connection entry does; a new sync needs a `source`. */
function resolveEntries(
   stored: readonly (SyncRecord | Sync)[],
   incoming: readonly ApiSync[],
): ApiSync[] {
   const byName = new Map(stored.map((sync) => [sync.name, sync]));
   return incoming.map((entry) => {
      const before = byName.get(entry.name);
      if (!before) {
         if (typeof entry.source !== "string") {
            throw new SyncInvalidError(
               `Sync "${entry.name}" is new, and needs a \`source\`: the dlt source it reads.`,
               { sync: entry.name, field: "source" },
            );
         }
         if (typeof entry.package !== "string") {
            throw new SyncInvalidError(
               `Sync "${entry.name}" is new, and needs a \`package\`: the package that owns it.`,
               { sync: entry.name, field: "package" },
            );
         }
         return entry;
      }
      if (isBareEntry(entry as unknown as Record<string, unknown>)) {
         return toApiSync(before);
      }
      return {
         ...entry,
         source: entry.source ?? before.source,
         package: entry.package ?? before.package,
         settings:
            entry.settings === undefined ? before.settings : entry.settings,
      };
   });
}

/** What `incoming` makes of the `stored` syncs, as they are stored. A sync whose `source` an entry changes starts with no secrets: a credential was given for the source it was given to, and an entry that wants it for another sends it again. */
function mergeEntries(
   stored: readonly (SyncRecord | Sync)[],
   incoming: readonly ApiSync[],
): SyncInput[] {
   const resolved = resolveEntries(stored, incoming);
   const sources = new Map(resolved.map((entry) => [entry.name, entry.source]));
   const base = stored.map((sync) =>
      sources.get(sync.name) === sync.source
         ? toApiSync(sync)
         : { ...toApiSync(sync), secrets: {} },
   );
   return mergeSyncs(base, resolved).map(toSyncInput);
}

/** Refuses secrets over what a child's environment carries; run over the merged record, since an update keeps the stored keys. */
function assertSecretsFit(name: string, secrets: Record<string, string>): void {
   const total = Object.values(secrets).reduce(
      (n, value) => n + Buffer.byteLength(value),
      0,
   );
   if (total > MAX_SECRETS_BYTES) {
      throw new SyncInvalidError(
         `Sync "${name}": its secrets are over 1 MiB together, which a child's environment cannot carry.`,
         { sync: name, field: "secrets" },
      );
   }
}

/** A merged sync as it is stored: settings default to none, and an empty or null secret is a removed one. */
function toSyncInput(sync: ApiSync): SyncInput {
   const secrets: Record<string, string> = {};
   for (const [key, value] of Object.entries(sync.secrets ?? {})) {
      if (typeof value === "string" && value !== "") secrets[key] = value;
   }
   assertSecretsFit(sync.name, secrets);
   // resolveEntries gave a new sync both; the schema leaves them optional for a stored one.
   if (sync.source === undefined || sync.package === undefined) {
      throw new SyncInvalidError(
         `Sync "${sync.name}" needs a \`source\` and a \`package\`.`,
         {
            sync: sync.name,
            field: sync.source === undefined ? "source" : "package",
         },
      );
   }
   return {
      name: sync.name,
      source: sync.source,
      package: sync.package,
      settings: sync.settings ?? {},
      secrets,
   };
}

/** What a merge starts from: the stored definition. */
function toApiSync(record: SyncRecord | Sync): ApiSync {
   return {
      name: record.name,
      source: record.source,
      package: record.package,
      settings: record.settings,
      secrets: record.secrets,
   };
}

function toSync(record: SyncRecord): Sync {
   return {
      name: record.name,
      source: record.source,
      package: record.package,
      settings: record.settings,
      secrets: record.secrets,
   };
}

/**
 * The environment's `syncs` as a push sent them, checked before anything is
 * written. `decide` merges them against the list the writing transaction
 * reads, in an environment change or in `SyncService.apply`.
 */
export class SyncPlan {
   private before = new Set<string>();
   private next: SyncInput[] = [];

   constructor(readonly incoming: ApiSync[]) {}

   /** The list every sync the environment has: what it leaves out is removed, with its secrets. */
   readonly decide = (current: readonly (SyncRecord | Sync)[]): SyncInput[] => {
      this.before = new Set(current.map((sync) => sync.name));
      this.next = mergeEntries(current, this.incoming);
      return this.next;
   };

   /** The names the last `decide` added. */
   get added(): string[] {
      return this.next
         .map((sync) => sync.name)
         .filter((name) => !this.before.has(name));
   }
}

// A sync is read through its name; nothing here runs one.
export class SyncService {
   constructor(private readonly repository: () => ResourceRepository) {}

   async get(environment: string, name: string): Promise<Sync | null> {
      const repository = this.repository();
      const row = await repository.getEnvironmentByName(environment);
      const record = row ? await repository.getSync(row.id, name) : null;
      return record ? toSync(record) : null;
   }

   async list(environment: string): Promise<Sync[]> {
      const repository = this.repository();
      const row = await repository.getEnvironmentByName(environment);
      if (!row) return [];
      return (await repository.listSyncs(row.id)).map(toSync);
   }

   /** The names of the environment's syncs, read without their secrets. */
   async names(environment: string): Promise<string[]> {
      const repository = this.repository();
      const row = await repository.getEnvironmentByName(environment);
      return row ? repository.listSyncNames(row.id) : [];
   }

   // Fails fast (400) before anything changes; apply() resolves again inside its transaction.
   async plan(
      environment: string,
      raw: unknown,
      // A live write (REST or push), not a boot, restore or reload from config.
      { request }: { request: boolean },
   ): Promise<SyncPlan> {
      const incoming = parseSyncs(raw, request);
      // Read whatever the path: an environment with no row has none, and a refusal must come before any change.
      const stored = await this.list(environment);
      // Before anything is written: what apply() would store must fit, so it is the same computation.
      mergeEntries(stored, incoming);
      return new SyncPlan(incoming);
   }

   /** The syncs a plan would store, in their public view, merged against what is stored now. Stores nothing. */
   async preview(environment: string, plan: SyncPlan): Promise<ApiSync[]> {
      return plan.decide(await this.list(environment)).map(toPublicSync);
   }

   /** Writes a plan's syncs on their own, as a create does (an update's go in its environment change); the environment's row is bound before. Answers the names it added. */
   async apply(environment: string, plan: SyncPlan): Promise<string[]> {
      const written = await this.repository().updateSyncs(
         environment,
         plan.decide,
      );
      if (!written) {
         logger.warn(
            `Syncs of environment "${environment}" were not stored: it has no row`,
         );
      }
      return plan.added;
   }
}
