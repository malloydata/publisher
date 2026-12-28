// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import express from "express";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import request from "supertest";
import { EnvironmentNotFoundError } from "../errors";
import { registerVersionRoutes } from "../routes/versions";
import { Environment } from "../service/environment/environment";
import type {
   ConfigFreezeReader,
   PackageLookup,
} from "../service/server_root/environment_ports";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { createDuckDBRepository } from "../storage/duckdb/DuckDBRepository";
import { initializeSchema } from "../storage/duckdb/schema";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { VersionController } from "./version.controller";

// A build process's lost install reads from `PUT …/versions/{v}/manifest`: each of a
// missing environment, package and version is its own 404 reason, and a
// manifest that cannot be fetched is MANIFEST_UNAVAILABLE, never a 404. The
// version service and registry are real; only the environment lookup is a fake.

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "pkg";
const MODEL = `source: base is duckdb.sql("SELECT 1 AS a")\n`;

let root: string;
let db: DuckDBConnection;
let env: Environment;

beforeEach(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "manifest-not-found-")),
   );
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath);
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES (?, ?, ?, now(), now())",
      [ENV_ID, ENV, envPath],
   );
   env = await Environment.create(ENV, envPath, []);
   env.bindVersions(createDuckDBRepository(db), ENV_ID, {
      downloaderFor: (_packageName, location) => async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
   });
});

afterEach(async () => {
   await env.closeAllConnections().catch(() => undefined);
   await db.close();
   fs.rmSync(root, { recursive: true, force: true });
});

async function publish(version: string): Promise<void> {
   const location = path.join(root, "sources", version);
   writePackageFiles(
      location,
      { "m.malloy": MODEL },
      { manifest: { name: PKG, version } },
   );
   await env.getVersionService()!.publish(
      PKG,
      async (stagingPath) => {
         await fs.promises.cp(location, stagingPath, { recursive: true });
      },
      { sourceLocation: location, promotion: "on-publish" },
   );
}

function app() {
   const store = fakeOf<PackageLookup & ConfigFreezeReader>({
      publisherConfigIsFrozen: false,
      getEnvironment: async (name: unknown) => {
         if (String(name) !== ENV) {
            throw new EnvironmentNotFoundError(`Environment ${name} not found`);
         }
         return env;
      },
   });
   const server = express();
   server.use(express.json());
   registerVersionRoutes(
      server,
      "/api/v0/environments/:environmentName/packages/:packageName",
      new VersionController(store),
   );
   return server;
}

const put = (environment: string, pkg: string, version: string, body = {}) =>
   request(app())
      .put(
         `/api/v0/environments/${environment}/packages/${pkg}/versions/${version}/manifest`,
      )
      .send(body);

describe("PUT …/versions/{v}/manifest answers what is missing", () => {
   it("a missing environment is ENVIRONMENT_NOT_FOUND", async () => {
      const res = await put("gone", PKG, "1.0.0");
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("ENVIRONMENT_NOT_FOUND");
   });

   it("a package the server holds nowhere is PACKAGE_NOT_FOUND", async () => {
      const res = await put(ENV, "gone", "1.0.0");
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("PACKAGE_NOT_FOUND");
   });

   it("a package without that version is VERSION_NOT_FOUND", async () => {
      await publish("1.0.0");
      const res = await put(ENV, PKG, "9.9.9");
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("VERSION_NOT_FOUND");
   });

   it("a package registered with no versions is VERSION_NOT_FOUND, not PACKAGE_NOT_FOUND", async () => {
      env.registerConfiguredPackage("unversioned");
      const res = await put(ENV, "unversioned", "1.0.0");
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("VERSION_NOT_FOUND");
   });

   it("a manifest that cannot be fetched is MANIFEST_UNAVAILABLE, never a 404", async () => {
      await publish("1.0.0");
      const res = await put(ENV, PKG, "1.0.0", {
         manifestLocation: path.join(root, "no-such-manifest.json"),
      });
      // Nothing at the location: the caller's input, 400.
      expect(res.status).toBe(400);
      expect(res.body.reason).toBe("MANIFEST_UNAVAILABLE");
   });

   it.skipIf(process.platform === "win32" || process.getuid?.() === 0)(
      "a manifest this server cannot read from its own disk is a 500, not a location that refused it",
      async () => {
         await publish("1.0.0");
         const unreadable = path.join(root, "unreadable-manifest.json");
         fs.writeFileSync(unreadable, "{}");
         fs.chmodSync(unreadable, 0o000);
         try {
            const res = await put(ENV, PKG, "1.0.0", {
               manifestLocation: unreadable,
            });
            // The server's own disk refused it: the operator's to fix, never a retry.
            expect(res.status).toBe(500);
            expect(res.body.reason).not.toBe("MANIFEST_UNAVAILABLE");
            expect(res.headers["retry-after"]).toBeUndefined();
         } finally {
            fs.chmodSync(unreadable, 0o600);
         }
      },
   );

   it("every request-side 400 is INVALID_REQUEST, which the caller does not resend", async () => {
      await publish("1.0.0");
      const url = `/api/v0/environments/${ENV}/packages/${PKG}/versions/1.0.0/manifest`;
      const send = (body: string | object, type = "application/json") =>
         request(app()).put(url).set("content-type", type).send(body);
      const causes: Array<[string, () => Promise<request.Response>]> = [
         [
            "a relative path",
            () => send({ manifestLocation: "relative/m.json" }),
         ],
         ["a number", () => send({ manifestLocation: 7 })],
         ["an http URL", () => send({ manifestLocation: "http://h.test/m" })],
         ["an unknown field", () => send({ manifest: "x" })],
         ["an array body", () => send([1])],
         ["a body that is not JSON", () => send("not json", "text/plain")],
         ["malformed JSON", () => send("{", "application/json")],
         ["an empty contractLocation", () => send({ contractLocation: "" })],
      ];
      for (const [cause, call] of causes) {
         const res = await call();
         expect(res.status, cause).toBe(400);
         expect(res.body.reason, cause).toBe("INVALID_REQUEST");
         expect(typeof res.body.message, cause).toBe("string");
      }
   });

   it("a refusal that names its own reason keeps it: an unreadable contract is CONTRACT_UNREADABLE, one outside the roots is CONTRACT_LOCATION_NOT_ALLOWED", async () => {
      await publish("1.0.0");
      const missing = await put(ENV, PKG, "1.0.0", {
         contractLocation: path.join(root, "env", "no-such-contract.json"),
      });
      expect(missing.body.message).toContain("No contract could be read at");
      expect(missing.status).toBe(424);
      expect(missing.body.reason).toBe("CONTRACT_UNREADABLE");
      const outside = await put(ENV, PKG, "1.0.0", {
         contractLocation: path.join(os.tmpdir(), "elsewhere.json"),
      });
      expect(outside.status).toBe(424);
      expect(outside.body.reason).toBe("CONTRACT_LOCATION_NOT_ALLOWED");
      const link = await put(ENV, PKG, "1.0.0", {
         contractLocation: "https://h.test/c.json?sig=s3cr3t",
      });
      expect(link.status).toBe(424);
      expect(link.body.reason).toBe("CONTRACT_LOCATION_NOT_ALLOWED");
      expect(JSON.stringify(link.body)).not.toContain("s3cr3t");
   });

   it("reads a link only under an allowed root, also with a contractHash, and minds no contractHash alone", async () => {
      await publish("1.0.0");
      const link = await put(ENV, PKG, "1.0.0", {
         contractLocation: "https://h.test/c.json?sig=s3cr3t",
         contractHash: "not the hash",
      });
      expect(link.status).toBe(424);
      expect(link.body.reason).toBe("CONTRACT_LOCATION_NOT_ALLOWED");
      expect(JSON.stringify(link.body)).not.toContain("s3cr3t");
      const alone = await put(ENV, PKG, "1.0.0", { contractHash: 7 });
      expect(alone.status).toBe(200);
      const unread = await put(ENV, PKG, "1.0.0", {
         contractLocation: path.join(root, "env", "no-such-contract.json"),
         contractHash: "abc",
      });
      expect(unread.body.reason).toBe("CONTRACT_UNREADABLE");
   });

   it("a version id that is no version keeps VERSION_ID_INVALID, and an unreadable manifest keeps MANIFEST_UNAVAILABLE", async () => {
      await publish("1.0.0");
      const bad = await put(ENV, PKG, "not-a-version");
      expect(bad.status).toBe(400);
      expect(bad.body.reason).toBe("VERSION_ID_INVALID");
      const gone = await put(ENV, PKG, "1.0.0", {
         manifestLocation: path.join(root, "no-such-manifest.json"),
      });
      expect(gone.status).toBe(400);
      expect(gone.body.reason).toBe("MANIFEST_UNAVAILABLE");
   });

   it("every 404 of the route carries one of its three reasons, never none", async () => {
      await publish("1.0.0");
      for (const [environment, pkg, version] of [
         ["gone", PKG, "1.0.0"],
         [ENV, "gone", "1.0.0"],
         [ENV, PKG, "9.9.9"],
      ]) {
         const res = await put(environment, pkg, version);
         expect(res.status).toBe(404);
         expect([
            "ENVIRONMENT_NOT_FOUND",
            "PACKAGE_NOT_FOUND",
            "VERSION_NOT_FOUND",
         ]).toContain(res.body.reason);
      }
   });
});

describe("every version route names a package held nowhere", () => {
   const base = (pkg: string) => `/api/v0/environments/${ENV}/packages/${pkg}`;
   const routes: [string, (pkg: string) => request.Test][] = [
      [
         "GET …/versions/{v}",
         (pkg) => request(app()).get(`${base(pkg)}/versions/1.0.0`),
      ],
      [
         "PATCH …/versions/{v}",
         (pkg) =>
            request(app())
               .patch(`${base(pkg)}/versions/1.0.0`)
               .send({ archived: true }),
      ],
      [
         "DELETE …/versions/{v}",
         (pkg) => request(app()).delete(`${base(pkg)}/versions/1.0.0`),
      ],
      [
         "PUT …/latest",
         (pkg) =>
            request(app())
               .put(`${base(pkg)}/latest`)
               .send({ version: "1.0.0" }),
      ],
      [
         "GET …/versions/{v}/inputs",
         (pkg) => request(app()).get(`${base(pkg)}/versions/1.0.0/inputs`),
      ],
      [
         "PUT …/versions/{v}/inputs",
         (pkg) =>
            request(app())
               .put(`${base(pkg)}/versions/1.0.0/inputs`)
               .send({ generation: 1, handles: [] }),
      ],
      [
         "GET …/versions/{v}/contract",
         (pkg) => request(app()).get(`${base(pkg)}/versions/1.0.0/contract`),
      ],
      [
         "POST …/versions/{v}/checks",
         (pkg) =>
            request(app())
               .post(`${base(pkg)}/versions/1.0.0/checks`)
               .send({ mode: "refused" }),
      ],
   ];

   it.each(routes)("%s: PACKAGE_NOT_FOUND", async (_name, call) => {
      const res = await call("gone");
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("PACKAGE_NOT_FOUND");
   });

   it.each(routes)(
      "%s: a package that exists without the version is VERSION_NOT_FOUND",
      async (_name, call) => {
         await publish("2.0.0");
         const res = await call(PKG);
         expect(res.status).toBe(404);
         expect(res.body.reason).toBe("VERSION_NOT_FOUND");
      },
   );

   it("GET …/versions: PACKAGE_NOT_FOUND", async () => {
      const res = await request(app()).get(`${base("gone")}/versions`);
      expect(res.status).toBe(404);
      expect(res.body.reason).toBe("PACKAGE_NOT_FOUND");
   });
});

describe("GET …/versions/{v}/contract on a held version with no contract", () => {
   it("stays a 404 with no reason", async () => {
      await publish("1.0.0");
      // Its contract is in no store, so a server that starts now has none.
      await env.closeAllConnections();
      env = await Environment.create(ENV, path.join(root, "env"), []);
      env.bindVersions(createDuckDBRepository(db), ENV_ID, {
         downloaderFor: () => async () => {},
      });
      const res = await request(app()).get(
         `/api/v0/environments/${ENV}/packages/${PKG}/versions/1.0.0/contract`,
      );
      expect(res.status).toBe(404);
      expect(res.body.reason).toBeUndefined();
   });
});

describe("a held version with no loaded copy is a reasonless 404, never PACKAGE_NOT_FOUND", () => {
   const url = `/api/v0/environments/${ENV}/packages/${PKG}/versions/1.0.0`;

   it.each([
      ["GET …/inputs", () => request(app()).get(`${url}/inputs`)],
      [
         "PUT …/inputs",
         () =>
            request(app())
               .put(`${url}/inputs`)
               .send({ generation: 1, handles: [] }),
      ],
   ])("%s", async (_name, call) => {
      await publish("1.0.0");
      // The race: the copy is evicted between the registry read and the load.
      const versions = env.getVersionService()!;
      const spy = spyOn(versions, "getLoaded").mockResolvedValue(null);
      const res = await call();
      spy.mockRestore();
      expect(res.status).toBe(404);
      expect(res.body.reason).toBeUndefined();
   });
});
