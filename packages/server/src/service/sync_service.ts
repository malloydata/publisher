// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../api";
import { BadRequestError } from "../errors";
import { assertSafePackageName } from "../path_safety";
import { logger } from "../logger";
import {
   isSecretFieldName,
   namesSecretConfigValue,
   redactSecrets,
} from "../redaction";
import { settings } from "../settings";
import type {
   ResourceRepository,
   SyncInput,
   SyncRecord,
} from "../storage/DatabaseInterface";
import { isBareEntry, mergeSyncs } from "./connection_public_view";
import { RESERVED_DUCKDB_CATALOG_NAMES } from "./reserved_catalog_names";
import { SYNC_NAME, SYNC_SOURCE_BUILTIN, SYNC_SOURCE_FILE } from "./sync_names";

type ApiSync = components["schemas"]["Sync"];

/** A dlt source with its settings and write-only secrets, in the environment that holds it. */
export interface Sync {
   name: string;
   source: string;
   /** The package that owns the sync: its declarations are the ones that may read it. */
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
      throw new BadRequestError(
         `A sync has the name ${JSON.stringify(name)}, which breaks the rule for a sync name: lowercase letters, digits and underscores, starting with a letter, at most 63 characters (${SYNC_NAME.source}).`,
      );
   }
   if (RESERVED_SYNC_NAMES.has(name)) {
      throw new BadRequestError(
         `Sync name "${name}" is reserved (${[...RESERVED_SYNC_NAMES].join(", ")}). Choose another.`,
      );
   }
   return name;
}

/** A built-in, or a file in `sync.sourcesDir` named without a path: refused on a live write without the setting, warned at boot or reload. */
function assertSyncSource(source: string, name: string, request: boolean) {
   if (SYNC_SOURCE_BUILTIN.test(source)) return;
   if (!SYNC_SOURCE_FILE.test(source)) {
      throw new BadRequestError(
         `Sync "${name}": \`source\` ${JSON.stringify(source)} must be \`builtin:<name>\` or \`<name>.py:<function>\`, with no path (${SYNC_SOURCE_BUILTIN.source} or ${SYNC_SOURCE_FILE.source}).`,
      );
   }
   if (settings.get("sync.sourcesDir")) return;
   const message = `Sync "${name}": \`source\` ${JSON.stringify(source)} names a file, and this server has no \`sync.sourcesDir\` (PUBLISHER_SYNC_SOURCES_DIR, --sync-sources-dir) to read one from.`;
   if (request) {
      throw new BadRequestError(`${message} Use \`builtin:<name>\`.`);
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

/** The path, through objects and arrays at any depth, of the first `settings` entry that `matches` its key (undefined in an array) and value. */
function findInSettings(
   value: unknown,
   matches: (key: string | undefined, inner: unknown) => boolean,
   path = "",
): string | undefined {
   const entries = Array.isArray(value)
      ? value.map((inner, i) => [`${path}[${i}]`, undefined, inner] as const)
      : isPlainObject(value)
        ? Object.entries(value).map(
             ([key, inner]) =>
                [path ? `${path}.${key}` : key, key, inner] as const,
          )
        : [];
   for (const [at, key, inner] of entries) {
      if (matches(key, inner)) return at;
      const found = findInSettings(inner, matches, at);
      if (found !== undefined) return found;
   }
   return undefined;
}

/** Whether `value` is a URL that carries a query string, userinfo or a fragment, any of which can carry a credential. */
function isUrlWithCredential(value: string): boolean {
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
 * {@link normalizeKey} writes them. Narrow on purpose: a key not listed here that
 * contains a secret's name is refused, whatever it holds, since a missed
 * credential is read back by anyone who can read the environment.
 */
const HARMLESS_KEY_PREFIXES: readonly string[] = [
   // `bypass_cache`, `bypass_auth_check`: flags and modes, which "pass" in "bypass" names.
   "bypass",
];
const HARMLESS_KEYS: ReadonlySet<string> = new Set([
   // The scheme of a token, `bearer`, not the token.
   "tokentype",
   // A count of tokens, as a string.
   "maxtokens",
   // The name of a tokenizer, `bpe`.
   "tokenizer",
   // SASL's mechanism name, `PLAIN`.
   "saslmechanism",
   // Where a cookie applies, not its value.
   "cookiedomain",
   "cookiepath",
   // A direction, which holds "pass" in "compass".
   "compassmode",
]);

/** A key as {@link HARMLESS_KEYS} lists it: lower case, with no `_`, `-` or `.`. */
const normalizeKey = (key: string) => key.toLowerCase().replace(/[-_.]/g, "");

const isHarmlessKey = (key: string) => {
   const k = normalizeKey(key);
   return (
      HARMLESS_KEYS.has(k) ||
      HARMLESS_KEY_PREFIXES.some((prefix) => k.startsWith(prefix))
   );
};

// Any value under a secret's name is refused, and so is any string, of any length, under a key that merely contains one (`stripe_api_key`, `dbpassword`) unless the key is listed as harmless; a number or a flag under a containing key (`bypass_cache: true`) is not a credential.
const namesCredential = (key: string | undefined, inner: unknown) =>
   key !== undefined &&
   (isSecretFieldName(key) ||
      (typeof inner === "string" &&
         namesSecretConfigValue(key) &&
         !isHarmlessKey(key)));
const isCredentialUrl = (_key: string | undefined, inner: unknown) =>
   typeof inner === "string" && isUrlWithCredential(inner);
// The operator audience, which leaves a storage location alone.
const isCredentialShaped = (_key: string | undefined, inner: unknown) =>
   typeof inner === "string" && redactSecrets(inner, "operator") !== inner;

// Entries come back as sent, so a merge can tell an omitted `secrets` from an empty one; no message quotes a secret, its key or a settings value.
export function parseSyncs(raw: unknown, request: boolean): ApiSync[] {
   if (!Array.isArray(raw)) {
      throw new BadRequestError(
         "The `syncs` of an environment must be a list.",
      );
   }
   const seen = new Set<string>();
   return raw.map((entry: unknown) => {
      if (!isPlainObject(entry)) {
         throw new BadRequestError("Each sync must be an object.");
      }
      const name = assertSyncName(entry["name"]);
      if (seen.has(name)) {
         throw new BadRequestError(`The sync "${name}" is listed twice.`);
      }
      seen.add(name);
      const unknown = Object.keys(entry).filter(
         (k) => !SYNC_FIELDS.has(k) && !READ_ONLY_FIELDS.includes(k),
      );
      if (unknown.length > 0) {
         throw new BadRequestError(
            `Sync "${name}" has ${unknown.length === 1 ? "a field" : "fields"} it does not define: ${unknown.map((k) => JSON.stringify(k)).join(", ")}.`,
         );
      }
      const { source, package: owner, settings: syncSettings, secrets } = entry;
      // Left out, it is the stored sync's (resolveEntries); a sync that is new still needs one.
      if (owner !== undefined) {
         if (typeof owner !== "string" || owner.trim() === "") {
            throw new BadRequestError(
               `Sync "${name}": \`package\` must be the package that owns it.`,
            );
         }
         assertSafePackageName(owner);
      }
      // Left out, it is the stored sync's (resolveEntries); a sync that is new still needs one.
      if (source !== undefined) {
         if (typeof source !== "string" || source.trim() === "") {
            throw new BadRequestError(
               `Sync "${name}": \`source\` must be the dlt source it reads.`,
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
         throw new BadRequestError(
            `Sync "${name}": \`settings\` must be an object.`,
         );
      }
      const credential = findInSettings(syncSettings, namesCredential);
      if (credential !== undefined) {
         throw new BadRequestError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credential}" is treated as a credential. Put it in \`secrets\`; a key that is harmless can be added to HARMLESS_KEYS in packages/server/src/service/sync_service.ts.`,
         );
      }
      const credentialUrl = findInSettings(syncSettings, isCredentialUrl);
      if (credentialUrl !== undefined) {
         throw new BadRequestError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credentialUrl}" is a URL with a query string, userinfo or fragment, which can carry a credential. Put it in \`secrets\`.`,
         );
      }
      const credentialValue = findInSettings(syncSettings, isCredentialShaped);
      if (credentialValue !== undefined) {
         throw new BadRequestError(
            `Sync "${name}": \`settings\` is returned on a read, and its key "${credentialValue}" holds a value shaped like a credential. Put it in \`secrets\`.`,
         );
      }
      if (secrets !== undefined && secrets !== null) {
         if (
            !isPlainObject(secrets) ||
            Object.values(secrets).some(
               (value) => value !== null && typeof value !== "string",
            )
         ) {
            throw new BadRequestError(
               `Sync "${name}": \`secrets\` must be an object of strings.`,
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
            throw new BadRequestError(
               `Sync "${name}": a sync secret must be at least ${MIN_SECRET_CHARS} characters; use the source's API token or a longer secret.`,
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
            throw new BadRequestError(
               `Sync "${name}": a secret holds a NUL byte or is over 128 KiB less 64 bytes, which an environment variable cannot carry.`,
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
            throw new BadRequestError(
               `Sync "${entry.name}" is new, and needs a \`source\`: the dlt source it reads.`,
            );
         }
         if (typeof entry.package !== "string") {
            throw new BadRequestError(
               `Sync "${entry.name}" is new, and needs a \`package\`: the package that owns it.`,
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

/** Refuses secrets over what a child's environment carries; run over the merged record, since an update keeps the stored keys. */
function assertSecretsFit(name: string, secrets: Record<string, string>): void {
   const total = Object.values(secrets).reduce(
      (n, value) => n + Buffer.byteLength(value),
      0,
   );
   if (total > MAX_SECRETS_BYTES) {
      throw new BadRequestError(
         `Sync "${name}": its secrets are over 1 MiB together, which a child's environment cannot carry.`,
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

/** The environment's `syncs` as a push sent them, checked before anything is written. */
export interface SyncPlan {
   incoming: ApiSync[];
   /** A live write (REST or push), not a boot, restore or reload from config: a file `source` without `sync.sourcesDir` is refused rather than warned. */
   request: boolean;
   /** The list is every sync the environment has: one it omits is removed. */
   replace: boolean;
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

   // Fails fast (400) before anything changes; apply() resolves again inside its transaction.
   async plan(
      environment: string,
      raw: unknown,
      {
         replace,
         request,
      }: {
         replace: boolean;
         // A live write (REST or push), not a boot, restore or reload from config.
         request: boolean;
      },
   ): Promise<SyncPlan> {
      const incoming = parseSyncs(raw, request);
      // Read whatever the path: an environment with no row has none, and a refusal must come before any change.
      const stored = await this.list(environment);
      // apply() resolves again, against what it reads inside its transaction.
      const resolved = resolveEntries(stored, incoming);
      // Before anything is written: what apply() would store must fit, so it is the same computation.
      mergeSyncs(stored.map(toApiSync), resolved).map(toSyncInput);
      return { incoming, replace, request };
   }

   /** Counts the writes completed, so a read stamped before one can tell its list may be behind it, whatever the store's isolation. */
   private writes = 0;

   /** What a read taken now is stamped with: the writes completed so far. */
   get stamp(): number {
      return this.writes;
   }

   /** Writes a plan's syncs, which the environment's row is bound before; answers the names it added. */
   async apply(environment: string, plan: SyncPlan): Promise<string[]> {
      const before = new Set<string>();
      const written = await this.repository()
         .updateSyncs(environment, (current) => {
            before.clear();
            for (const sync of current) before.add(sync.name);
            const incoming = resolveEntries(current, plan.incoming);
            const merged = mergeSyncs(current.map(toApiSync), incoming).map(
               toSyncInput,
            );
            // A replacement removes what it leaves out, with its secrets.
            const sent = new Set(merged.map((sync) => sync.name));
            const unlisted = plan.replace
               ? []
               : current.filter((sync) => !sent.has(sync.name));
            return [...unlisted.map(toSyncInput), ...merged];
         })
         .finally(() => {
            this.writes++;
         });
      if (!written) {
         logger.warn(
            `Syncs of environment "${environment}" were not stored: it has no row`,
         );
      }
      return (written ?? [])
         .map((sync) => sync.name)
         .filter((name) => !before.has(name));
   }
}
