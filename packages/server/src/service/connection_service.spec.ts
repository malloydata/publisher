// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import sinon from "sinon";
import { components } from "../api";
import {
   BadRequestError,
   ConnectionNotFoundError,
   FrozenConfigError,
} from "../errors";
import { buildEnvironmentMalloyConfig } from "./connection";
import { ConnectionService } from "./connection_service";
import { sessionBroker } from "./sessions/instance";
import { Environment } from "./environment";
import { fakeOf } from "../test_helpers/store_fakes";
import type { ConnectionAdmin } from "./environment_ports";

type ApiConnection = components["schemas"]["Connection"];

describe("service/connection_service", () => {
   let connectionService: ConnectionService;
   let mockEnvironmentStore: Record<string, unknown>;
   let mockRepository: Record<string, unknown>;

   beforeEach(() => {
      mockRepository = {
         getEnvironmentByName: sinon.stub(),
         getConnectionByName: sinon.stub(),
         deleteConnection: sinon.stub(),
      };

      mockEnvironmentStore = {
         finishedInitialization: Promise.resolve(),
         publisherConfigIsFrozen: false,
         getEnvironment: sinon.stub(),
         updateConnection: sinon.stub(),
         addConnection: sinon.stub(),
         storageManager: {
            getRepository: sinon.stub().returns(mockRepository),
         },
      };

      connectionService = new ConnectionService(
         fakeOf<ConnectionAdmin>(mockEnvironmentStore),
      );
   });

   afterEach(() => {
      sinon.restore();
   });

   describe("getConnection", () => {
      it("should return connection, project, and repository", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            path: "/test/path",
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
         };

         const mockDbConnection = {
            id: "conn-123",
            environmentId: "project-123",
            name: "test-connection",
            type: "postgres" as const,
            config: {},
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
            postgresConnection: {
               host: "localhost",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "pass",
            },
         };

         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            mockDbProject,
         );
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(
            mockDbConnection,
         );

         const result = await connectionService.getConnection(
            "test-project",
            "test-connection",
         );

         expect(result.dbEnvironment).toEqual(mockDbProject);
         expect(result.dbConnection).toEqual(mockDbConnection);
         expect(result.repository).toBeDefined();
      });

      it("should throw error when project not found", async () => {
         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            null,
         );

         await expect(
            connectionService.getConnection("non-existent", "test-connection"),
         ).rejects.toThrow('Environment "non-existent" not found in database');
      });

      it("should throw ConnectionNotFoundError when connection not found", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            path: "/test/path",
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
         };

         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            mockDbProject,
         );
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);

         await expect(
            connectionService.getConnection("test-project", "non-existent"),
         ).rejects.toThrow(ConnectionNotFoundError);
      });
   });

   describe("addConnection", () => {
      it("should add a new connection successfully", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            path: "/test/path",
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
         };

         const newConnection: ApiConnection = {
            name: "new-connection",
            type: "postgres",
            postgresConnection: {
               host: "localhost",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "pass",
            },
         };

         const mockProject = {
            listApiConnections: sinon.stub().returns([]),
            listStorageDestinations: sinon.stub().returns([]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test/path" },
         };

         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            mockDbProject,
         );
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);
         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.addConnection(
            "test-project",
            "new-connection",
            newConnection,
         );

         expect(
            (mockEnvironmentStore.addConnection as sinon.SinonStub).called,
         ).toBe(true);
         expect(mockProject.updateConnections.called).toBe(true);
      });

      it("releases the candidate's session registrations when storing it fails", async () => {
         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves({
            id: "project-123",
            name: "test-project",
            path: "/test/path",
         });
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);
         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves({
            listApiConnections: sinon.stub().returns([]),
            listStorageDestinations: sinon.stub().returns([]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test/path" },
         });
         (mockEnvironmentStore.addConnection as sinon.SinonStub).rejects(
            new Error("store failed"),
         );
         const err = await connectionService
            .addConnection("test-project", "limited", {
               name: "limited",
               type: "postgres",
               sessionLimit: 1,
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 1,
                  databaseName: "candidate_db",
                  userName: "u",
               },
            })
            .catch((e) => e);
         expect((err as Error).message).toBe("store failed");
         await new Promise((r) => setTimeout(r, 20));
         // Its sessionLimit no longer lowers the database's cap.
         expect(
            sessionBroker()
               .status()
               .some((d) =>
                  d.connections.some((c) => c.connection === "limited"),
               ),
         ).toBe(false);
      });

      it("should add a connection whose name a storage destination also holds", async () => {
         // The two namespaces are independent, so a tenant naming their connection
         // after the tier's destination is legal and must not read as a duplicate.
         // Driven against a REAL Environment: a stub would answer whatever it was
         // told, and the claim here is about which list the service consults.
         const envPath = fs.mkdtempSync(
            path.join(os.tmpdir(), "publisher-conn-service-"),
         );
         try {
            const destination: ApiConnection = {
               name: "shared",
               type: "ducklake",
               ducklakeConnection: {
                  catalog: {
                     postgresConnection: {
                        host: "catalog.internal",
                        databaseName: "ducklake",
                        userName: "publisher",
                        password: "catalog-secret",
                     },
                  },
                  storage: { bucketUrl: "gs://managed-tier/org_a" },
               },
            };
            const malloyConfig = buildEnvironmentMalloyConfig([], envPath);
            const environment = new Environment(
               "test-project",
               envPath,
               malloyConfig,
               malloyConfig.apiConnections,
               [destination],
            );

            (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves({
               id: "project-123",
               name: "test-project",
               path: envPath,
               createdAt: new Date(),
               updatedAt: new Date(),
               revision: 1,
            });
            (mockRepository.getConnectionByName as sinon.SinonStub).resolves(
               null,
            );
            (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
               environment,
            );

            await connectionService.addConnection("test-project", "shared", {
               name: "shared",
               type: "postgres",
               postgresConnection: {
                  host: "tenant.example.com",
                  port: 5432,
                  databaseName: "analytics",
                  userName: "tenant",
                  password: "tenant-secret",
               },
            } as ApiConnection);

            // The connection landed, and the destination of the same name is
            // untouched — still a ducklake, still pointed at its own catalog.
            expect(environment.getApiConnection("shared").type).toBe(
               "postgres",
            );
            expect(
               environment.listStorageDestinations().map((d) => d.name),
            ).toEqual(["shared"]);
            expect(
               environment.getStorageDestination("shared").ducklakeConnection
                  ?.storage?.bucketUrl,
            ).toBe("gs://managed-tier/org_a");
         } finally {
            fs.rmSync(envPath, { recursive: true, force: true });
         }
      });

      it("should throw FrozenConfigError when config is frozen", async () => {
         mockEnvironmentStore.publisherConfigIsFrozen = true;

         await expect(
            connectionService.addConnection("test-project", "new-connection", {
               name: "new-connection",
               type: "postgres",
            } as ApiConnection),
         ).rejects.toThrow(FrozenConfigError);
      });

      it("should throw error when project not found", async () => {
         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            null,
         );

         await expect(
            connectionService.addConnection("non-existent", "new-connection", {
               name: "new-connection",
               type: "postgres",
            } as ApiConnection),
         ).rejects.toThrow('Environment "non-existent" not found in database');
      });

      it("should throw error when connection already exists", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            path: "/test/path",
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
         };

         const existingConnection = {
            id: "conn-123",
            name: "existing-connection",
         };

         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            mockDbProject,
         );
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(
            existingConnection,
         );

         await expect(
            connectionService.addConnection(
               "test-project",
               "existing-connection",
               {
                  name: "existing-connection",
                  type: "postgres",
               } as ApiConnection,
            ),
         ).rejects.toThrow(
            'Connection "existing-connection" already exists in environment "test-project"',
         );
      });

      it("should add connection to existing connections list", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            path: "/test/path",
            createdAt: new Date(),
            updatedAt: new Date(),
            revision: 1,
         };

         const existingConnection: ApiConnection = {
            name: "existing-connection",
            type: "postgres",
            postgresConnection: {
               host: "existing-host",
               port: 5432,
               databaseName: "existing-db",
               userName: "user",
               password: "pass",
            },
         };

         const newConnection: ApiConnection = {
            name: "new-connection",
            type: "bigquery",
            bigqueryConnection: {
               defaultProjectId: "my-project",
            },
         };

         const mockProject = {
            listApiConnections: sinon.stub().returns([existingConnection]),
            listStorageDestinations: sinon.stub().returns([]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test/path" },
         };

         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves(
            mockDbProject,
         );
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);
         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.addConnection(
            "test-project",
            "new-connection",
            newConnection,
         );

         expect(mockProject.updateConnections.called).toBe(true);
      });
   });

   describe("a readableSchemas entry a storage destination builds into", () => {
      const lake = (
         name: string,
         ducklakeExtra: object = {},
         extra: object = {},
      ) =>
         ({
            name,
            type: "ducklake",
            ...extra,
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "catalog.internal",
                     port: 5432,
                     databaseName: "ducklake",
                     userName: "publisher",
                     password: "catalog-secret",
                  },
                  metadataSchema: "lake",
               },
               storage: { bucketUrl: `gs://managed-tier/${name}` },
               ...ducklakeExtra,
            },
         }) as ApiConnection;
      let envPath: string;
      let environment: Environment;
      const plain = lake("models", {}, { managed: true });
      const listing = lake(
         "models",
         { readableSchemas: ["materialized"] },
         { managed: true },
      );

      beforeEach(() => {
         envPath = fs.mkdtempSync(
            path.join(os.tmpdir(), "publisher-conn-service-"),
         );
         const malloyConfig = buildEnvironmentMalloyConfig([plain], envPath);
         environment = new Environment(
            "test-project",
            envPath,
            malloyConfig,
            malloyConfig.apiConnections,
            [lake("managed", { destinationSchema: "materialized" })],
         );
         (mockRepository.getEnvironmentByName as sinon.SinonStub).resolves({
            id: "project-123",
            name: "test-project",
         });
         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            environment,
         );
      });

      afterEach(() => {
         fs.rmSync(envPath, { recursive: true, force: true });
      });

      it("is refused on add, before anything is persisted", async () => {
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);
         await expect(
            connectionService.addConnection("test-project", "second", {
               ...listing,
               name: "second",
            }),
         ).rejects.toThrow(BadRequestError);
         expect(
            (mockEnvironmentStore.addConnection as sinon.SinonStub).called,
         ).toBe(false);
         expect(environment.listApiConnections().map((c) => c.name)).toEqual([
            "models",
         ]);
      });

      it("is refused on update, before anything is persisted", async () => {
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves({
            id: "conn-1",
            name: "models",
            config: plain,
         });
         await expect(
            connectionService.updateConnection("test-project", "models", {
               ducklakeConnection: listing.ducklakeConnection,
            }),
         ).rejects.toThrow(BadRequestError);
         expect(
            (mockEnvironmentStore.updateConnection as sinon.SinonStub).called,
         ).toBe(false);
      });

      it("checks a destinations-only update against a connection add that is still persisting", async () => {
         await environment.update({
            name: "test-project",
            storageDestinations: [
               lake("managed", { destinationSchema: "elsewhere" }),
            ],
         });
         (mockRepository.getConnectionByName as sinon.SinonStub).resolves(null);
         let persisted!: () => void;
         (mockEnvironmentStore.addConnection as sinon.SinonStub).returns(
            new Promise<void>((resolve) => (persisted = resolve)),
         );
         const add = connectionService.addConnection("test-project", "second", {
            ...listing,
            name: "second",
         });
         await new Promise((resolve) => setTimeout(resolve, 0));
         const update = environment.update({
            name: "test-project",
            storageDestinations: [
               lake("managed", { destinationSchema: "materialized" }),
            ],
         });
         await new Promise((resolve) => setTimeout(resolve, 0));
         persisted();
         await add;
         await expect(update).rejects.toThrow(BadRequestError);
         expect(
            environment.listStorageDestinations()[0].ducklakeConnection
               ?.destinationSchema,
         ).toBe("elsewhere");
      });
   });

   describe("updateConnection", () => {
      it("should update a connection successfully", async () => {
         const mockDbProject = {
            id: "project-123",
            name: "test-project",
            metadata: { location: "/test/path" },
         };

         const mockDbConnection: ApiConnection = {
            name: "test-connection",
            type: "postgres",
            postgresConnection: {
               host: "localhost",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "pass",
            },
         };

         const mockProject = {
            listStorageDestinations: sinon.stub().returns([]),
            listApiConnections: sinon.stub().returns([
               mockDbConnection,
               {
                  name: "other-connection",
                  type: "postgres",
                  postgresConnection: {
                     host: "other-host",
                     port: 5432,
                     databaseName: "other-db",
                     userName: "user",
                     password: "pass",
                  },
               },
            ]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test/path" },
         };

         // ✅ Fix: Use proper stub pattern
         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbEnvironment: mockDbProject,
            dbConnection: mockDbConnection,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);

         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         const updates: Partial<ApiConnection> = {
            type: "postgres",
            postgresConnection: {
               host: "new-host",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "pass",
            },
         };

         await connectionService.updateConnection(
            "test-project",
            "test-connection",
            updates,
         );

         expect(
            getConnectionStub.calledWith("test-project", "test-connection"),
         ).toBe(true);

         expect(
            (mockEnvironmentStore.getEnvironment as sinon.SinonStub).calledWith(
               "test-project",
               false,
            ),
         ).toBe(true);

         expect(mockProject.updateConnections.called).toBe(true);

         expect(
            (mockEnvironmentStore.updateConnection as sinon.SinonStub).called,
         ).toBe(true);
         const updateCall = (
            mockEnvironmentStore.updateConnection as sinon.SinonStub
         ).getCall(0);
         expect(updateCall.args[0].name).toBe("test-connection");
         expect(updateCall.args[1]).toBe("project-123");
      });

      it("should throw FrozenConfigError when config is frozen", async () => {
         mockEnvironmentStore.publisherConfigIsFrozen = true;

         await expect(
            connectionService.updateConnection(
               "test-project",
               "test-connection",
               {},
            ),
         ).rejects.toThrow(FrozenConfigError);
      });

      it("should preserve other connections when updating one", async () => {
         const connection1: ApiConnection = {
            name: "conn-1",
            type: "postgres",
            postgresConnection: {
               host: "host-1",
               port: 5432,
               databaseName: "db-1",
               userName: "user",
               password: "pass",
            },
         };

         const connection2: ApiConnection = {
            name: "conn-2",
            type: "postgres",
            postgresConnection: {
               host: "host-2",
               port: 3306,
               databaseName: "db-2",
               userName: "user",
               password: "pass",
            },
         };

         const mockDbProject = {
            id: "project-123",
            metadata: { location: "/test" },
         };

         const mockProject = {
            listStorageDestinations: sinon.stub().returns([]),
            listApiConnections: sinon
               .stub()
               .returns([connection1, connection2]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test" },
         };

         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbEnvironment: mockDbProject,
            dbConnection: connection1,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);

         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.updateConnection("test-project", "conn-1", {
            type: "postgres",
            postgresConnection: {
               host: "updated-host",
               port: 5432,
               databaseName: "db-1",
               userName: "user",
               password: "pass",
            },
         });

         expect(mockProject.updateConnections.called).toBe(true);

         const updateCall = mockProject.updateConnections.getCall(0);
         const apiConnections = updateCall.args[1];

         expect(apiConnections).toHaveLength(2);
      });

      it("should merge partial updates with existing connection", async () => {
         const existingConnection: ApiConnection = {
            name: "test-conn",
            type: "postgres",
            postgresConnection: {
               host: "old-host",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "old-pass",
            },
         };

         const mockDbProject = {
            id: "project-123",
            metadata: { location: "/test" },
         };

         const mockProject = {
            listApiConnections: sinon.stub().returns([existingConnection]),
            listStorageDestinations: sinon.stub().returns([]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test" },
         };

         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbEnvironment: mockDbProject,
            dbConnection: existingConnection,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);

         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         const partialUpdate: Partial<ApiConnection> = {
            type: "postgres",
            postgresConnection: {
               host: "new-host",
               port: 5432,
               databaseName: "test-db",
               userName: "user",
               password: "old-pass",
            },
         };

         await connectionService.updateConnection(
            "test-project",
            "test-conn",
            partialUpdate,
         );

         expect(
            (mockEnvironmentStore.updateConnection as sinon.SinonStub).called,
         ).toBe(true);
         const updateCall = (
            mockEnvironmentStore.updateConnection as sinon.SinonStub
         ).getCall(0);
         const updatedConn = updateCall.args[0];

         expect(updatedConn.name).toBe("test-conn");
         expect(updatedConn.type).toBe("postgres");
         expect(updatedConn.postgresConnection.host).toBe("new-host");
         expect(updatedConn.postgresConnection.port).toBe(5432);
         expect(updatedConn.postgresConnection.databaseName).toBe("test-db");
      });

      it("should use dbConnection from getConnection instead of searching again", async () => {
         const dbConnection: ApiConnection = {
            name: "test-conn",
            type: "postgres",
            postgresConnection: {
               host: "db-host",
               port: 5432,
               databaseName: "db-name",
               userName: "user",
               password: "pass",
            },
         };

         const mockDbProject = {
            id: "project-123",
            metadata: { location: "/test" },
         };

         const mockProject = {
            listApiConnections: sinon.stub().returns([dbConnection]),
            listStorageDestinations: sinon.stub().returns([]),
            updateConnections: sinon.stub(),
            metadata: { location: "/test" },
         };

         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbEnvironment: mockDbProject,
            dbConnection: dbConnection,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);

         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.updateConnection("test-project", "test-conn", {
            type: "postgres",
            postgresConnection: {
               host: "updated-host",
               port: 5432,
               databaseName: "db-name",
               userName: "user",
               password: "pass",
            },
         });

         expect(getConnectionStub.calledOnce).toBe(true);

         const updateCall = (
            mockEnvironmentStore.updateConnection as sinon.SinonStub
         ).getCall(0);
         expect(updateCall.args[0].name).toBe("test-conn");
         expect(updateCall.args[0].type).toBe("postgres");
      });
   });

   describe("deleteConnection", () => {
      it("should delete a connection successfully", async () => {
         const mockDbConnection = {
            id: "conn-123",
            name: "test-connection",
            type: "postgres",
         };

         const mockProject = {
            deleteConnection: sinon.stub(),
         };

         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbConnection: mockDbConnection,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);

         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.deleteConnection(
            "test-project",
            "test-connection",
         );

         expect(
            mockProject.deleteConnection.calledWith("test-connection"),
         ).toBe(true);
         expect(
            (mockRepository.deleteConnection as sinon.SinonStub).calledWith(
               "conn-123",
            ),
         ).toBe(true);
      });

      it("should defer DuckDB file cleanup until the previous config release callback", async () => {
         const connectionName = "local-file";
         const duckdbConnection: ApiConnection = {
            name: connectionName,
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [],
            },
         };
         const mockDbConnection = {
            id: "conn-123",
            name: duckdbConnection.name,
            type: "duckdb",
            config: duckdbConnection,
         };
         const mockProject = {
            listStorageDestinations: sinon.stub().returns([]),
            listApiConnections: sinon.stub().returns([duckdbConnection]),
            getApiConnection: sinon.stub().returns(duckdbConnection),
            updateConnections: sinon.stub(),
            deleteDuckDBConnection: sinon.stub().resolves(),
            metadata: { location: "/test/path" },
         };
         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.resolves({
            dbConnection: mockDbConnection,
            repository: mockRepository,
         } as unknown as Awaited<
            ReturnType<typeof connectionService.getConnection>
         >);
         (mockEnvironmentStore.getEnvironment as sinon.SinonStub).resolves(
            mockProject,
         );

         await connectionService.deleteConnection(
            "test-project",
            connectionName,
         );

         expect(mockProject.deleteDuckDBConnection.called).toBe(false);
         const releaseCallback = mockProject.updateConnections.getCall(0)
            .args[2] as () => Promise<void>;

         expect(typeof releaseCallback).toBe("function");
         await releaseCallback();
         expect(
            mockProject.deleteDuckDBConnection.calledWith(connectionName),
         ).toBe(true);
      });

      it("should throw FrozenConfigError when config is frozen", async () => {
         mockEnvironmentStore.publisherConfigIsFrozen = true;

         await expect(
            connectionService.deleteConnection(
               "test-project",
               "test-connection",
            ),
         ).rejects.toThrow(FrozenConfigError);
      });

      it("should throw error when connection not found", async () => {
         const getConnectionStub = sinon.stub(
            connectionService,
            "getConnection",
         );
         getConnectionStub.rejects(
            new ConnectionNotFoundError(
               'Connection "non-existent" not found in environment "test-project"',
            ),
         );

         await expect(
            connectionService.deleteConnection("test-project", "non-existent"),
         ).rejects.toThrow(ConnectionNotFoundError);
      });
   });
});
