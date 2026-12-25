// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Builds, drops, listings, cleanups and loads attach a storage destination
// from its stored config, and a build federates its source from the source's:
// neither goes through a connection lookup. A secret the store could not
// decrypt reads as its envelope there too, which must never reach the
// database as the password.

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { randomBytes } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { components } from "../../api";
import { ConnectionSecretUnreadableError } from "../../errors";
import {
   UNREADABLE_SECRET,
   UNREADABLE_UNNAMED,
} from "../../storage/sealed_values";
import { makeKeyring, seal } from "../../storage/secret_cipher";
import { installSettings } from "../../test_helpers/settings_env";
import { loadStorageTable } from "../admin/storage_table_load";
import { buildGeneration } from "../materialization/run/materialization_build_session";
import {
   cleanupStorageFiles,
   createStorageSchemas,
   dropStorageTable,
   expireGenerationSnapshots,
   listStorageTables,
} from "../materialization/run/storage_admin";
import { getSchemasForConnection } from "./db_utils";

type ApiConnection = components["schemas"]["Connection"];

const PASSWORD = "made-up-catalog-password";

/** A secret sealed under a key this server does not hold. */
const sealedElsewhere = (field: string) =>
   seal(
      JSON.stringify("made-up-secret"),
      makeKeyring(randomBytes(32).toString("hex"), undefined).current!,
      {
         table: "storage_destinations",
         rowId: "some-row",
         field: field.split("."),
      },
   );

/** A Postgres that asks for a password, records it, and refuses the login. */
async function startPasswordRecorder() {
   const passwords: string[] = [];
   let connects = 0;
   const server = net.createServer((socket) => {
      connects++;
      let buffered = Buffer.alloc(0);
      let started = false;
      socket.on("error", () => undefined);
      socket.on("data", (chunk) => {
         buffered = Buffer.concat([buffered, chunk]);
         for (;;) {
            // The startup message has no type byte; every later one does.
            const at = started ? 1 : 0;
            if (buffered.length < at + 4) return;
            const length = buffered.readInt32BE(at) + at;
            if (buffered.length < length) return;
            const message = buffered.subarray(0, length);
            buffered = buffered.subarray(length);
            if (started) {
               if (message[0] === 0x70) {
                  passwords.push(message.toString("utf8", 5, length - 1));
               }
               const fields = Buffer.from(
                  "SFATAL\0VFATAL\0C28P01\0Mrefused\0\0",
               );
               const head = Buffer.alloc(5);
               head[0] = 0x45;
               head.writeInt32BE(fields.length + 4, 1);
               socket.end(Buffer.concat([head, fields]));
               return;
            }
            const code = message.readInt32BE(4);
            if (code === 80877103 || code === 80877104) {
               socket.write("N"); // No TLS, no GSS encryption.
               continue;
            }
            started = true;
            // AuthenticationCleartextPassword.
            socket.write(Buffer.from([0x52, 0, 0, 0, 8, 0, 0, 0, 3]));
         }
      });
   });
   await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve()),
   );
   return {
      port: (server.address() as net.AddressInfo).port,
      passwords,
      connects: () => connects,
      reset() {
         passwords.length = 0;
         connects = 0;
      },
      close: () =>
         new Promise<void>((resolve) => server.close(() => resolve())),
   };
}

describe("a stored secret the store could not decrypt, attached without a lookup", () => {
   let recorder: Awaited<ReturnType<typeof startPasswordRecorder>>;
   let environmentPath: string;
   let restoreSettings: () => void;

   beforeAll(async () => {
      recorder = await startPasswordRecorder();
   });
   afterAll(() => recorder.close());

   beforeEach(() => {
      recorder.reset();
      environmentPath = mkdtempSync(join(tmpdir(), "publisher-unreadable-"));
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
      }).restore;
   });
   afterEach(() => {
      restoreSettings();
      rmSync(environmentPath, { recursive: true, force: true });
   });

   const postgres = (password: string) => ({
      host: "127.0.0.1",
      port: recorder.port,
      databaseName: "d",
      userName: "u",
      password,
   });
   const lake = (secrets: {
      password?: string;
      secretAccessKey?: string;
   }): ApiConnection => ({
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: postgres(secrets.password ?? PASSWORD),
         },
         storage: {
            bucketUrl: "s3://made-up/data/",
            s3Connection: {
               accessKeyId: "made-up-id",
               secretAccessKey: secrets.secretAccessKey ?? "made-up-key",
            },
         },
      },
   });

   /** Every operation that attaches a destination from its config. */
   const onDestination: Record<
      string,
      (destinationConnection: ApiConnection) => Promise<unknown>
   > = {
      build: (destinationConnection) =>
         buildGeneration({
            destinationName: "lake",
            destinationConnection,
            sourceConnection: {
               name: "warehouse",
               type: "postgres",
               postgresConnection: postgres(PASSWORD),
            },
            buildSQL: "SELECT 1 AS x",
            physicalTableName: "t",
            environmentPath,
         }),
      drop: (destinationConnection) =>
         dropStorageTable({
            destinationName: "lake",
            destinationConnection,
            physicalTableName: "t",
            environmentPath,
         }),
      list: (destinationConnection) =>
         listStorageTables({
            destinationName: "lake",
            destinationConnection,
            schemaName: "main",
            environmentPath,
         }),
      "create schemas": (destinationConnection) =>
         createStorageSchemas({
            destinationName: "lake",
            destinationConnection,
            schemas: ["s"],
            environmentPath,
         }),
      "expire snapshots": (destinationConnection) =>
         expireGenerationSnapshots({
            destinationName: "lake",
            destinationConnection,
            snapshots: [1],
            keep: new Set(),
         }),
      "clean up files": (destinationConnection) =>
         cleanupStorageFiles({
            destinationName: "lake",
            destinationConnection,
            snapshotsOlderThan: new Date(0),
            filesOlderThan: new Date(0),
         }),
      load: (destinationConnection) =>
         loadStorageTable({
            destinationName: "lake",
            destinationConnection,
            schemaName: "main",
            tableName: "t",
            uri: "s3://made-up/data/in.csv",
            format: "csv",
            mode: "create",
            record: {
               publisherTable: 1,
               kind: "copy",
               requestDigest: "d",
               created: true,
            },
            assertLockHeld: async () => undefined,
         }),
   };

   /** The refusal, typed and naming `field`, with nothing sent anywhere. */
   async function expectRefused(
      name: string,
      field: string,
      work: () => Promise<unknown>,
   ): Promise<void> {
      const error = await work().then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(recorder.passwords).toEqual([]);
      expect(recorder.connects()).toBe(0);
      expect(error).toBeInstanceOf(ConnectionSecretUnreadableError);
      const { message } = error as Error;
      expect(message).toContain(`Connection "${name}"`);
      expect(message).toContain(`(${field})`);
      expect(message).not.toContain("$pubsec$");
   }

   it("a readable password does reach this database, so the refusals below mean something", async () => {
      await onDestination.list!(lake({})).catch(() => undefined);
      expect(recorder.passwords).toContain(PASSWORD);
   });

   for (const operation of Object.keys(onDestination)) {
      it(`refuses to ${operation} on a destination whose catalog password is unreadable`, async () => {
         const field = "ducklakeConnection.catalog.postgresConnection.password";
         await expectRefused("lake", field, () =>
            onDestination[operation]!(
               lake({ password: sealedElsewhere(field) }),
            ),
         );
      });

      it(`refuses to ${operation} on a destination whose storage secret is unreadable`, async () => {
         const field =
            "ducklakeConnection.storage.s3Connection.secretAccessKey";
         await expectRefused("lake", field, () =>
            onDestination[operation]!(
               lake({ secretAccessKey: sealedElsewhere(field) }),
            ),
         );
      });
   }

   it("refuses what the store answers for one: a mark at the field, or one for the whole catalog", async () => {
      const password = "ducklakeConnection.catalog.postgresConnection.password";
      await expectRefused("lake", password, () =>
         onDestination.list!(lake({ password: UNREADABLE_SECRET })),
      );
      const unnamed = lake({});
      await expectRefused("lake", "ducklakeConnection.secrets", () =>
         onDestination.list!({
            ...unnamed,
            ducklakeConnection: {
               ...unnamed.ducklakeConnection!,
               secrets: UNREADABLE_UNNAMED,
            } as ApiConnection["ducklakeConnection"],
         }),
      );
   });

   it("refuses a build whose source's password is unreadable", async () => {
      const field = "postgresConnection.password";
      await expectRefused("warehouse", field, () =>
         buildGeneration({
            destinationName: "file",
            destinationConnection: { name: "file", type: "duckdb" },
            sourceConnection: {
               name: "warehouse",
               type: "postgres",
               postgresConnection: postgres(sealedElsewhere(field)),
            },
            buildSQL: "SELECT 1 AS x",
            physicalTableName: "t",
            environmentPath,
         }),
      );
   });

   it("sends another Publisher no unreadable token", async () => {
      const field = "publisherConnection.accessToken";
      await expectRefused("remote", field, () =>
         getSchemasForConnection(
            {
               name: "remote",
               type: "publisher",
               publisherConnection: {
                  connectionUri: `http://127.0.0.1:${recorder.port}/api/v0/x`,
                  accessToken: sealedElsewhere(field),
               },
            },
            undefined as never,
         ),
      );
   });
});
