// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3's acceptance: "a connection write never reads
// or writes another resource (repository call log)". Every repository method
// the service calls is recorded, so a new read of another resource shows up
// here, not only a new write.

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../../api";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { fakeOf } from "../../test_helpers/store_fakes";
import { buildEnvironmentMalloyConfig } from "./connection";
import { ConnectionService } from "../../usecases/connections";
import { Environment } from "../environment/environment";
import type { ConnectionAdmin } from "../server_root/environment_ports";

type ApiConnection = components["schemas"]["Connection"];

const ENV_ID = "env-1";

function postgres(name: string, host: string): ApiConnection {
   return {
      name,
      type: "postgres",
      postgresConnection: {
         host,
         port: 5432,
         databaseName: "analytics",
         userName: "u",
         password: "p",
      },
   } as ApiConnection;
}

describe("a connection write touches only its own row", () => {
   let envPath: string;
   let environment: Environment;
   let calls: { method: string; args: unknown[] }[];
   let service: ConnectionService;
   const stored = new Map<string, { id: string; config: ApiConnection }>();

   beforeEach(() => {
      envPath = fs.mkdtempSync(path.join(os.tmpdir(), "conn-call-log-"));
      const existing = [postgres("warehouse", "old.example.com")];
      const config = buildEnvironmentMalloyConfig(existing, envPath);
      environment = new Environment(
         "analytics",
         envPath,
         config,
         config.apiConnections,
         [],
      );
      spyOn(environment, "catalogId").mockReturnValue(ENV_ID);
      stored.clear();
      stored.set("warehouse", { id: "conn-1", config: existing[0] });
      calls = [];
      const implemented: Record<string, (...args: never[]) => unknown> = {
         createConnection: async () => ({}),
         getConnectionByName: async (_env: string, name: string) => {
            const row = stored.get(name);
            return row
               ? { id: row.id, environmentId: ENV_ID, name, config: row.config }
               : null;
         },
         updateConnection: async () => ({}),
         deleteConnection: async () => undefined,
      };
      // Any method not implemented above is a read or write this path must
      // not make: recorded, then refused.
      const repository = new Proxy(
         {},
         {
            get:
               (_t, method: string) =>
               (...args: unknown[]) => {
                  calls.push({ method, args });
                  const fn = implemented[method];
                  if (!fn) throw new Error(`unexpected repository.${method}`);
                  return (fn as (...a: unknown[]) => unknown)(...args);
               },
         },
      );
      service = new ConnectionService(
         fakeOf<ConnectionAdmin>({
            finishedInitialization: Promise.resolve(),
            publisherConfigIsFrozen: false,
            getEnvironment: async () => environment,
            storageManager: {
               getRepository: () => repository as ResourceRepository,
               getCatalogDriver: () => ({ isUniqueViolation: () => false }),
            },
         }),
      );
   });

   afterEach(() => {
      fs.rmSync(envPath, { recursive: true, force: true });
   });

   const methods = () => calls.map((c) => c.method);

   it("POST writes its row and reads nothing", async () => {
      await service.addConnection(
         "analytics",
         "events",
         postgres("events", "new.example.com"),
      );
      expect(methods()).toEqual(["createConnection"]);
      expect(calls[0].args[0]).toMatchObject({
         environmentId: ENV_ID,
         name: "events",
         type: "postgres",
      });
   });

   it("POST of a name the environment already holds is refused before any call", async () => {
      await expect(
         service.addConnection(
            "analytics",
            "warehouse",
            postgres("warehouse", "x.example.com"),
         ),
      ).rejects.toThrow('Connection "warehouse" already exists');
      expect(methods()).toEqual([]);
   });

   it("POST of a name only the store holds answers that it already exists, from the row's unique key", async () => {
      const duplicate = new Error("duplicate key");
      const store = new ConnectionService(
         fakeOf<ConnectionAdmin>({
            finishedInitialization: Promise.resolve(),
            publisherConfigIsFrozen: false,
            getEnvironment: async () => environment,
            storageManager: {
               getRepository: () =>
                  ({
                     createConnection: async () => {
                        throw duplicate;
                     },
                  }) as unknown as ResourceRepository,
               getCatalogDriver: () => ({
                  isUniqueViolation: (err: unknown) => err === duplicate,
               }),
            },
         }),
      );
      await expect(
         store.addConnection(
            "analytics",
            "events",
            postgres("events", "new.example.com"),
         ),
      ).rejects.toThrow('Connection "events" already exists');
      // The environment kept its list: the candidate was not adopted.
      expect(environment.listApiConnections().map((c) => c.name)).toEqual([
         "warehouse",
      ]);
   });

   it("PATCH reads and writes its own row only", async () => {
      await service.updateConnection("analytics", "warehouse", {
         postgresConnection: { host: "new.example.com" },
      } as Partial<ApiConnection>);
      expect(methods()).toEqual(["getConnectionByName", "updateConnection"]);
      expect(calls[0].args).toEqual([ENV_ID, "warehouse"]);
      expect(calls[1].args[0]).toBe("conn-1");
   });

   it("DELETE reads and deletes its own row only", async () => {
      await service.deleteConnection("analytics", "warehouse");
      expect(methods()).toEqual(["getConnectionByName", "deleteConnection"]);
      expect(calls[1].args).toEqual(["conn-1"]);
   });
});
