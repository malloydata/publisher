// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogDriver } from "../catalog_driver";
import type {
   InputObservationStore,
   StoredInputObservation,
} from "../DatabaseInterface";
import type { Row } from "./rows";

/** The `input_observations` table (migration 0041): what the last checks of each input found. */
export class InputObservationRepository implements InputObservationStore {
   constructor(private readonly db: CatalogDriver) {}

   async listInputObservations(): Promise<StoredInputObservation[]> {
      const rows = await this.db.all<Row>("SELECT * FROM input_observations");
      const time = (value: unknown) =>
         value === null || value === undefined
            ? null
            : new Date(value as string);
      return rows.map((row) => ({
         environmentId: row.environment_id as string,
         connectionName: row.connection_name as string,
         inputKey: row.input_key as string,
         connectionIdentity: row.connection_identity as string,
         readerVersion: Number(row.reader_version),
         lastAttempt: new Date(row.last_attempt as string),
         checkedAt: time(row.checked_at),
         observedSchema: (row.observed_schema as string | null) ?? null,
         changedAt: time(row.changed_at),
      }));
   }

   async putInputObservations(
      rows: readonly StoredInputObservation[],
   ): Promise<void> {
      if (rows.length === 0) return;
      await this.db.transaction(async (tx) => {
         for (const row of rows) {
            await tx.run(
               `INSERT INTO input_observations (environment_id, connection_name, input_key, connection_identity, reader_version, last_attempt, checked_at, observed_schema, changed_at)
                SELECT ?, ?, ?, ?, CAST(? AS INTEGER), CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP), CAST(? AS VARCHAR), CAST(? AS TIMESTAMP)
                 WHERE EXISTS (SELECT 1 FROM environments WHERE id = ?)
                ON CONFLICT (environment_id, connection_name, input_key) DO UPDATE SET
                   connection_identity = excluded.connection_identity,
                   reader_version = excluded.reader_version,
                   last_attempt = excluded.last_attempt,
                   checked_at = excluded.checked_at,
                   observed_schema = excluded.observed_schema,
                   changed_at = excluded.changed_at
                 WHERE input_observations.last_attempt <= excluded.last_attempt`,
               [
                  row.environmentId,
                  row.connectionName,
                  row.inputKey,
                  row.connectionIdentity,
                  row.readerVersion,
                  row.lastAttempt.toISOString(),
                  row.checkedAt?.toISOString() ?? null,
                  row.observedSchema,
                  row.changedAt?.toISOString() ?? null,
                  row.environmentId,
               ],
            );
         }
      });
   }
}
