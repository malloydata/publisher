// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isDeepStrictEqual } from "node:util";
import type { CredentialInput, CredentialRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import {
   credentialRowId,
   deleteSecrets,
   readOwnSecrets,
   secretRef,
   writeSecrets,
} from "../secrets";
import { Row, rowRevision, rowTimestamps } from "./rows";

const SELECT_CREDENTIALS = "SELECT * FROM credentials WHERE environment_id = ?";

/** The credentials these rows hold, each with its own secrets. */
async function credentialsOf(
   q: CatalogQueries,
   rows: Row[],
): Promise<CredentialRecord[]> {
   const idOf = (row: Row) =>
      credentialRowId(row.environment_id as string, row.name as string);
   const read = await readOwnSecrets(
      q,
      "credentials",
      rows.map((row) => ({ id: idOf(row), secret_ref: row.secret_ref })),
   );
   return rows.map((row) => mapToCredential(row, read.get(idOf(row)) ?? {}));
}

// An environment's delete removes its credentials in its own cascade (EnvironmentRepository).
export class CredentialRepository {
   constructor(private db: CatalogDriver) {}

   // The rows and their secrets in one transaction, so a write between the two statements is never half read.
   async list(environmentId: string): Promise<CredentialRecord[]> {
      return this.db.transaction(async (tx) =>
         credentialsOf(
            tx,
            await tx.all<Row>(`${SELECT_CREDENTIALS} ORDER BY name`, [
               environmentId,
            ]),
         ),
      );
   }

   /** Reads, decides and writes in one transaction, so a concurrent push is never merged over a stale read; answers the names it added, removed or changed, or undefined when the environment has no row. */
   async update(
      environment: string,
      decide: (current: CredentialRecord[]) => CredentialInput[],
   ): Promise<string[] | undefined> {
      return this.db.transaction(async (tx) => {
         const env = await tx.get<Row>(
            "SELECT id FROM environments WHERE name = ?",
            [environment],
         );
         if (!env) return undefined;
         return replaceCredentials(tx, env.id as string, decide);
      });
   }
}

/**
 * The environment's credentials as `decide` makes them from what `tx` reads,
 * written on `tx` (an environment change's transaction, or `update`'s):
 * answers the names it added, removed or changed.
 */
export async function replaceCredentials(
   tx: CatalogQueries,
   environmentId: string,
   decide: (current: CredentialRecord[]) => CredentialInput[],
): Promise<string[]> {
   const stored = await credentialsOf(
      tx,
      await tx.all<Row>(`${SELECT_CREDENTIALS} ORDER BY name`, [environmentId]),
   );
   return write(tx, environmentId, stored, decide(stored));
}

/** The same statements however many credentials: a delete of what is no longer listed (and of its secrets), an upsert of what changed (and of its secrets). The names of those added, removed or changed. */
async function write(
   tx: CatalogQueries,
   environmentId: string,
   stored: CredentialRecord[],
   next: CredentialInput[],
): Promise<string[]> {
   const kept = new Set(next.map((credential) => credential.name));
   const dropped = stored.filter((credential) => !kept.has(credential.name));
   if (dropped.length > 0) {
      await tx.run(
         `DELETE FROM credentials WHERE environment_id = ? AND name IN (${dropped.map(() => "?").join(", ")})`,
         [environmentId, ...dropped.map((credential) => credential.name)],
      );
      await deleteSecrets(
         tx,
         "credentials",
         dropped.map((credential) =>
            credentialRowId(environmentId, credential.name),
         ),
      );
   }
   const byName = new Map(
      stored.map((credential) => [credential.name, credential]),
   );
   const differs = ({ name, settings, secrets }: CredentialInput) => {
      const before = byName.get(name);
      return (
         !before ||
         !isDeepStrictEqual(before.settings, settings) ||
         !isDeepStrictEqual(before.secrets, secrets)
      );
   };
   const writes = next
      .map(({ name, settings, secrets }) => ({
         name,
         settings,
         sendsSecrets: Object.keys(secrets).length > 0,
         secrets: Object.fromEntries(
            Object.entries(secrets).filter(([, value]) => value !== null),
         ),
      }))
      .filter(
         (credential) =>
            differs(credential) ||
            (byName.get(credential.name)?.secretsUnreadable === true &&
               credential.sendsSecrets),
      );
   // Clearing a secret that no key opens changes nothing a read answered.
   const changed = [...dropped, ...writes.filter(differs)].map((c) => c.name);
   if (writes.length === 0) return changed;
   const now = new Date().toISOString();
   // A credential whose stored secret no key opens reads with none; a write
   // that sends none for the same `auth.type` keeps the stored row rather than
   // deleting the only copy, which setting the right key would read again.
   const keeps = (credential: (typeof writes)[number]) => {
      const before = byName.get(credential.name);
      return (
         before?.secretsUnreadable === true &&
         before.settings.auth.type === credential.settings.auth.type &&
         !credential.sendsSecrets
      );
   };
   const owned = writes.map((credential) => ({
      id: credentialRowId(environmentId, credential.name),
      keep: keeps(credential),
      secrets:
         Object.keys(credential.secrets).length > 0 ? credential.secrets : null,
   }));
   await writeSecrets(
      tx,
      "credentials",
      owned.filter((entry) => !entry.keep),
      now,
   );
   await tx.run(
      `INSERT INTO credentials
          (environment_id, name, settings, secret_ref, created_at, updated_at)
       VALUES ${writes.map(() => "(?, ?, ?, ?, ?, ?)").join(", ")}
       ON CONFLICT (environment_id, name) DO UPDATE SET
          revision = credentials.revision + 1,
          settings = excluded.settings,
          secret_ref = excluded.secret_ref,
          updated_at = excluded.updated_at`,
      writes.flatMap((credential, i) => [
         environmentId,
         credential.name,
         JSON.stringify(credential.settings),
         owned[i].secrets === null && !owned[i].keep
            ? null
            : secretRef("credentials", owned[i].id),
         now,
         now,
      ]),
   );
   return changed;
}

function mapToCredential(
   row: Row,
   secrets: Record<string, unknown> | "unreadable",
): CredentialRecord {
   return {
      environmentId: row.environment_id as string,
      name: row.name as string,
      settings: JSON.parse(row.settings as string),
      ...(secrets === "unreadable"
         ? { secrets: {}, secretsUnreadable: true }
         : { secrets: secrets as Record<string, string> }),
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
