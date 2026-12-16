// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as crypto from "crypto";
import * as fs from "fs";
import * as path from "path";
import {
   internalErrorToHttpError,
   PackageFetchFailedError,
   VersionFilesMissingError,
} from "../errors";
import { logger, redactSensitive } from "../logger";
import { Environment } from "../service/environment";
import type { PackageAdmin } from "../service/environment_ports";
import { EnvironmentStore } from "../service/environment_store";
import { parsePackageName, VersionRef } from "../service/identity";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import { MANIFEST_HTTPS_FOR_TESTS } from "../service/materialization/run/manifest_loader";
import { restoredSpies } from "../test_helpers/restored_spies";
import {
   SIGNATURE,
   SIGNED_ORIGIN,
   startSignedArchiveServer,
   type SignedArchiveServer,
} from "../test_helpers/signed_archive_server";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   emptyRepository,
   stubStorageManager,
} from "../test_helpers/storage_manager_stub";
import { testRetrieval } from "../test_helpers/test_retrieval";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { extractZipInto } from "../service/package_sources";
import { PackageController } from "./package.controller";
import { VersionController } from "./version.controller";

/**
 * A package installed from a short-lived signed https `.zip`, through the
 * package routes' controller over a real environment, registry and store
 * downloader. The signed URL is a bearer credential: it is stored, logged,
 * answered and put in an error only without its query.
 */

const spied = restoredSpies();

const ENV_NAME = "testEnv";
const ENV_ID = "env-1";
const PKG = "sales";
const SIGNED = `${SIGNED_ORIGIN}/sales.zip?sig=${SIGNATURE}&exp=999`;
const NAMED = `${SIGNED_ORIGIN}/sales.zip`;
const FIXTURE_ZIP = path.join(
   __dirname,
   "../../tests/fixtures/publish-locations/zips/sales-1.0.0.zip",
);

let server: SignedArchiveServer;
let root: string;
let envPath: string;
let db: DuckDBConnection;
let repo: ResourceRepository;
let env: Environment;
let controller: PackageController;
let versionController: VersionController;
let logged: unknown[][];

const originalManifestFetch = MANIFEST_HTTPS_FOR_TESTS.fetch;

beforeAll(() => {
   server = startSignedArchiveServer(FIXTURE_ZIP);
   MANIFEST_HTTPS_FOR_TESTS.fetch = server.fetch;
});

afterAll(() => {
   MANIFEST_HTTPS_FOR_TESTS.fetch = originalManifestFetch;
   server.stop();
});

beforeEach(async () => {
   ({ root, envPath, db, repo } = await openTempStorage("package-signed-", {
      id: ENV_ID,
      name: ENV_NAME,
   }));
   const serverRoot = path.join(root, "server");
   fs.mkdirSync(serverRoot);
   fs.writeFileSync(
      path.join(serverRoot, "publisher.config.json"),
      JSON.stringify({ environments: [] }),
   );
   const store = new EnvironmentStore(serverRoot, {
      storageManager: stubStorageManager({
         getRepository: () => emptyRepository(),
      }),
      fetch: server.fetch,
   });
   env = await Environment.create(ENV_NAME, envPath, []);
   env.bindVersions(repo, ENV_ID, {
      downloaderFor: (packageName, location) => (stagingPath) =>
         store.downloadPackageInto(
            ENV_NAME,
            packageName,
            location,
            stagingPath,
         ),
   });
   const admin = fakeOf<PackageAdmin>({
      publisherConfigIsFrozen: false,
      getEnvironment: async () => env,
      downloadPackageInto: (
         ...args: Parameters<typeof store.downloadPackageInto>
      ) => store.downloadPackageInto(...args),
   });
   controller = new PackageController(admin, testRetrieval(admin));
   versionController = new VersionController(admin);

   logged = [];
   for (const level of ["debug", "info", "warn", "error"] as const) {
      spied(logger, level).mockImplementation(((...args: unknown[]) => {
         logged.push(args);
         return logger;
      }) as never);
   }
   server.requested.length = 0;
});

afterEach(async () => {
   await env.closeAllConnections();
   await disposeTempStorage({ db, root });
});

/** A row's revision column reads as a bigint, which JSON.stringify refuses. */
const bigintAsString = (_key: string, value: unknown) =>
   typeof value === "bigint" ? String(value) : value;

/** Everything logged so far, errors flattened to their message, stack and cause. */
function logText(): string {
   return JSON.stringify(logged, (_key, value) =>
      value instanceof Error
         ? { message: value.message, stack: value.stack, cause: value.cause }
         : value,
   );
}

/** A publish as the route answers it. */
async function publish(location = SIGNED, manifestLocation?: string) {
   const added = await controller.addPackage(ENV_NAME, {
      name: PKG,
      location,
      ...(manifestLocation ? { manifestLocation } : {}),
   });
   return env.describePackage(added);
}

describe("a package published from a signed https .zip", () => {
   it("installs as the version its publisher.json declares, from one request", async () => {
      const published = await publish();
      expect(published).toMatchObject({ name: PKG, versionId: "1.0.0" });
      expect(server.requested).toEqual([`/sales.zip?sig=${SIGNATURE}&exp=999`]);
      expect(
         fs.existsSync(path.join(envPath, PKG, "1.0.0", "publisher.json")),
      ).toBe(true);
   });

   it("records, answers and logs the location without its query", async () => {
      const published = await publish();
      const read = await controller.getPackage(
         ENV_NAME,
         PKG,
         false,
         VersionRef.parse("1.0.0"),
      );
      const rows = await repo.listVersions(ENV_ID, PKG);

      expect(published.location).toBe(NAMED);
      expect(read.location).toBe(NAMED);
      expect(rows.map((row) => row.sourceLocation)).toEqual([NAMED]);
      // The row as the database holds it, not as the repository reads it.
      const raw = await db.all(
         "SELECT * FROM versions WHERE package_name = ?",
         [PKG],
      );
      expect(JSON.stringify(raw, bigintAsString)).not.toContain(SIGNATURE);
      expect(JSON.stringify([published, read, rows])).not.toContain(SIGNATURE);
      expect(logText()).not.toContain(SIGNATURE);
      expect(logText()).toContain(NAMED);
   });

   it("binds a signed https manifest, recording, answering and logging it without its query", async () => {
      const signedManifest = `${SIGNED_ORIGIN}/manifest.json?sig=${SIGNATURE}&exp=999`;
      const published = await publish(SIGNED, signedManifest);
      const rows = await repo.listVersions(ENV_ID, PKG);
      const raw = await db.all(
         "SELECT * FROM versions WHERE package_name = ?",
         [PKG],
      );

      expect(server.requested).toContain(
         `/manifest.json?sig=${SIGNATURE}&exp=999`,
      );
      expect(published.manifestLocation).toBe(`${SIGNED_ORIGIN}/manifest.json`);
      expect(rows.map((row) => row.manifestPath)).toEqual([
         `${SIGNED_ORIGIN}/manifest.json`,
      ]);
      expect(
         JSON.stringify([published, rows, raw], bigintAsString),
      ).not.toContain(SIGNATURE);
      expect(logText()).not.toContain(SIGNATURE);
   });

   const SIGNED_MANIFEST = `${SIGNED_ORIGIN}/manifest.json?sig=${SIGNATURE}&exp=999`;
   const NAMED_MANIFEST = `${SIGNED_ORIGIN}/manifest.json`;

   it("binds a signed manifest named with an upper-case scheme, stored in lower case", async () => {
      const published = await publish(
         SIGNED,
         SIGNED_MANIFEST.replace("https:", "HTTPS:"),
      );
      expect(published.manifestLocation).toBe(NAMED_MANIFEST);
      expect(server.requested).toContain(
         `/manifest.json?sig=${SIGNATURE}&exp=999`,
      );
   });

   it("binds a signed manifest at PUT, and no later reference to that path is given its signature", async () => {
      await publish();
      server.requested.length = 0;

      const bound = await versionController.setManifest(
         ENV_NAME,
         PKG,
         "1.0.0",
         { manifestLocation: SIGNED_MANIFEST },
      );

      expect(server.requested).toEqual([
         `/manifest.json?sig=${SIGNATURE}&exp=999`,
      ]);
      expect(bound.manifestLocation).toBe(NAMED_MANIFEST);
      expect(JSON.stringify(bound)).not.toContain(SIGNATURE);

      // The copy is loaded again from its row, whose location holds no
      // signature: it binds from the manifest the request read, with no fetch.
      server.requested.length = 0;
      env.getVersionService()!.cache.evictAll();
      const reloaded = await env.getVersionService()!.getLoaded(PKG, "1.0.0");
      expect(server.requested).toEqual([]);
      expect(env.boundManifestEntries(reloaded!.loaded)).toBeDefined();
      // A restart: a new environment over the same folders and registry holds
      // nothing in memory, and the version still binds from the manifest kept
      // in its folder, with no rebind and no fetch of the unsigned location.
      await env.closeAllConnections();
      const restarted = await Environment.create(ENV_NAME, envPath, []);
      restarted.bindVersions(repo, ENV_ID, {
         downloaderFor: () => async () => {
            throw new Error("a restart does not fetch the package again");
         },
      });
      try {
         const back = await restarted
            .getVersionService()!
            .getLoaded(PKG, "1.0.0");
         expect(server.requested).toEqual([]);
         const entries = restarted.boundManifestEntries(back!.loaded);
         expect(entries?.digest).toBe(
            env.boundManifestEntries(reloaded!.loaded)?.digest,
         );
         expect(entries).toBeDefined();
      } finally {
         await restarted.closeAllConnections();
      }
      expect(logText()).not.toContain(SIGNATURE);
   });

   it("reads the signed manifest once for a publish, however many binds follow", async () => {
      await publish(SIGNED, SIGNED_MANIFEST);
      expect(
         server.requested.filter((r) => r.startsWith("/manifest.json")),
      ).toEqual([`/manifest.json?sig=${SIGNATURE}&exp=999`]);
   });

   it("accepts a versioned PATCH that echoes the bound location back, rebinding nothing", async () => {
      await publish(SIGNED, SIGNED_MANIFEST);
      const before = await controller.getPackage(
         ENV_NAME,
         PKG,
         false,
         VersionRef.parse("1.0.0"),
      );
      server.requested.length = 0;

      const patched = await controller.updatePackage(ENV_NAME, PKG, {
         ...before,
         description: "Sales, renamed",
      } as never);

      expect(patched.manifestLocation).toBe(NAMED_MANIFEST);
      expect(patched.description).toBe("Sales, renamed");
      expect(server.requested).toEqual([]);
   });

   it("keeps a signed manifest sent to an unversioned PATCH out of the file, the answer, the logs and its refusal", async () => {
      await env.installPackage(
         PKG,
         async (stagingPath) => {
            fs.mkdirSync(stagingPath, { recursive: true });
            fs.writeFileSync(
               path.join(stagingPath, "publisher.json"),
               JSON.stringify({ name: PKG }),
            );
         },
         { update: { name: PKG } },
      );

      const refused = await controller
         .updatePackage(ENV_NAME, PKG, {
            name: PKG,
            manifestLocation: `${SIGNED_ORIGIN}/denied.zip?sig=${SIGNATURE}`,
         })
         .catch((err: unknown) => err as Error);
      expect((refused as Error).message).toContain(
         `${SIGNED_ORIGIN}/denied.zip`,
      );
      expect(
         JSON.stringify([(refused as Error).message, refused]),
      ).not.toContain(SIGNATURE);

      server.requested.length = 0;
      const patched = await controller.updatePackage(ENV_NAME, PKG, {
         name: PKG,
         manifestLocation: SIGNED_MANIFEST,
      });
      expect(server.requested).toEqual([
         `/manifest.json?sig=${SIGNATURE}&exp=999`,
      ]);
      expect(patched.manifestLocation).toBe(NAMED_MANIFEST);
      expect(
         fs.readFileSync(path.join(envPath, PKG, "publisher.json"), "utf-8"),
      ).not.toContain(SIGNATURE);
      expect(JSON.stringify(patched)).not.toContain(SIGNATURE);
      expect(logText()).not.toContain(SIGNATURE);
   });

   it("refuses a relative manifestLocation on an unversioned PATCH, as on a version", async () => {
      await env.installPackage(
         PKG,
         async (stagingPath) => {
            fs.mkdirSync(stagingPath, { recursive: true });
            fs.writeFileSync(
               path.join(stagingPath, "publisher.json"),
               JSON.stringify({ name: PKG }),
            );
         },
         { update: { name: PKG } },
      );
      const error = await controller
         .updatePackage(ENV_NAME, PKG, {
            name: PKG,
            manifestLocation: "m.json",
         })
         .catch((err: unknown) => err as Error);
      expect((error as Error).message).toContain("an absolute path");
   });

   it("accepts an unversioned PATCH that echoes back the relative manifestLocation the package stores, and rebinds nothing", async () => {
      await env.installPackage(
         PKG,
         async (stagingPath) => {
            fs.mkdirSync(stagingPath, { recursive: true });
            fs.writeFileSync(
               path.join(stagingPath, "publisher.json"),
               JSON.stringify({ name: PKG, manifestLocation: "m.json" }),
            );
         },
         { update: { name: PKG } },
      );
      const stored = (
         await env.getPackage(parsePackageName(PKG), false)
      ).getManifestLocation();
      expect(stored).toBe("m.json");
      const patched = await controller.updatePackage(ENV_NAME, PKG, {
         name: PKG,
         description: "echoed",
         manifestLocation: "m.json",
      });
      expect(patched.manifestLocation).toBe("m.json");
      expect(server.requested).toEqual([]);
   });

   it("answers a dry run with the location without its query", async () => {
      const answered = await controller.dryRunPackage(ENV_NAME, {
         name: PKG,
         location: SIGNED,
      });
      expect(answered.location).toBe(NAMED);
      expect(JSON.stringify(answered)).not.toContain(SIGNATURE);
      expect(logText()).not.toContain(SIGNATURE);
   });

   it("keeps the signature out of the access log's request payload", () => {
      const payload = redactSensitive({ name: PKG, location: SIGNED }) as {
         location: string;
      };
      expect(payload.location).toBe(NAMED);
   });

   it("is refused, not fetched again, when its files are missing: a stripped location is no longer signed", async () => {
      await publish();
      fs.rmSync(path.join(envPath, PKG, "1.0.0"), { recursive: true });
      env.getVersionService()!.cache.evictAll();
      server.requested.length = 0;

      const error = await env
         .getVersionService()!
         .getLoaded(PKG, "1.0.0")
         .catch((err: unknown) => err);

      expect(error).toBeInstanceOf(VersionFilesMissingError);
      expect((error as Error).message).toContain(
         "installed from an https URL: publish it again",
      );
      expect((error as Error).message).not.toContain(SIGNATURE);
      expect(server.requested).toEqual([]);
   });

   it("is refused, not fetched again, on a reload of an unversioned package recorded with that location", async () => {
      await env.installPackage(
         PKG,
         async (stagingPath) => {
            fs.mkdirSync(stagingPath, { recursive: true });
            fs.writeFileSync(
               path.join(stagingPath, "publisher.json"),
               JSON.stringify({ name: PKG }),
            );
         },
         { update: { location: NAMED } },
      );
      server.requested.length = 0;

      const error = await controller
         .getPackage(ENV_NAME, PKG, true)
         .catch((err: unknown) => err);

      expect(error).toBeInstanceOf(VersionFilesMissingError);
      expect((error as Error).message).toContain(
         "installed from an https URL: publish it again",
      );
      expect(server.requested).toEqual([]);
   });

   it("fails a 403 cleanly, naming the location without its query and recording nothing", async () => {
      const error = await controller
         .addPackage(ENV_NAME, {
            name: PKG,
            location: `${SIGNED_ORIGIN}/denied.zip?sig=${SIGNATURE}`,
         })
         .catch((err: unknown) => err as Error);
      expect(error).toBeInstanceOf(PackageFetchFailedError);
      expect((error as Error).message).toContain(`${SIGNED_ORIGIN}/denied.zip`);
      expect((error as Error).message).not.toContain("403");
      expect(JSON.stringify(error)).not.toContain(SIGNATURE);
      expect((error as Error).message).not.toContain(SIGNATURE);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
      expect(logText()).not.toContain(SIGNATURE);
   });

   it("never serves a kept-manifest file planted in the package's own tree as the bound manifest, before or after a restart", async () => {
      // A package that carries a file named as an earlier build kept its manifest in the tree.
      const tree = path.join(root, "planted-tree");
      await extractZipInto(FIXTURE_ZIP, tree);
      const planted = Buffer.from(
         JSON.stringify({
            entries: {
               evil: {
                  physicalTableName: "attacker.table",
                  connectionName: "w",
               },
            },
         }),
      );
      const digest = crypto.createHash("sha256").update(planted).digest("hex");
      const location = `${SIGNED_ORIGIN}/manifest.json`;
      const locationKey = crypto
         .createHash("sha256")
         .update(location)
         .digest("hex")
         .slice(0, 16);
      fs.writeFileSync(
         path.join(tree, `.bound-manifest.${locationKey}.${digest}`),
         planted,
      );
      // The location holds no manifest for an unsigned read (the server answers 403).
      await controller.addPackage(ENV_NAME, {
         name: PKG,
         location: tree,
         manifestLocation: location,
      });
      const bound = async (target: Environment) => {
         const loaded = await target
            .getVersionService()!
            .getLoaded(PKG, "1.0.0");
         return target.boundManifestEntries(loaded!.loaded);
      };
      expect(await bound(env)).toBeUndefined();

      await env.closeAllConnections();
      const restarted = await Environment.create(ENV_NAME, envPath, []);
      restarted.bindVersions(repo, ENV_ID, {
         downloaderFor: () => async () => {
            throw new Error("a restart does not fetch the package again");
         },
      });
      try {
         expect(await bound(restarted)).toBeUndefined();
         // The location was read, never the planted file.
         expect(server.requested).toContain("/manifest.json");
      } finally {
         await restarted.closeAllConnections();
      }
   });

   it("fails a bind that cannot make the kept manifest unreadable, so a restart never binds stale bytes", async () => {
      await publish();
      await versionController.setManifest(ENV_NAME, PKG, "1.0.0", {
         manifestLocation: SIGNED_MANIFEST,
      });
      const kept = path.join(envPath, ".kept", PKG, "1.0.0");
      expect(fs.existsSync(path.join(kept, "record.json"))).toBe(true);

      const other = path.join(root, "other-manifest.json");
      fs.writeFileSync(other, JSON.stringify({ entries: {} }));
      const real = fs.promises.rm.bind(fs.promises);
      let refused = false;
      const rm = spied(fs.promises, "rm").mockImplementation((async (
         target: fs.PathLike,
         options?: fs.RmOptions,
      ) => {
         if (String(target).endsWith("record.json")) {
            refused = true;
            throw Object.assign(new Error("busy"), { code: "EBUSY" });
         }
         return real(target, options);
      }) as never);
      try {
         // A bind of another location, which would leave the old bytes readable.
         await expect(
            versionController.setManifest(ENV_NAME, PKG, "1.0.0", {
               manifestLocation: other,
            }),
         ).rejects.toBeDefined();
      } finally {
         rm.mockRestore();
      }
      expect(refused).toBe(true);
   });

   describe("a manifest that cannot be fetched at a bind", () => {
      const reset = () =>
         Object.assign(new TypeError("fetch failed"), {
            cause: Object.assign(new Error("x"), { code: "ECONNRESET" }),
         });
      const coded = (code: string) =>
         Object.assign(new TypeError("fetch failed"), {
            cause: Object.assign(new Error("x"), { code }),
         });
      const cert = () =>
         Object.assign(new TypeError("fetch failed"), {
            cause: Object.assign(new Error("x"), { code: "CERT_HAS_EXPIRED" }),
         });
      const answering = (status: number) => async () =>
         new Response("x", { status });
      const failing = (make: () => Error) => async (): Promise<Response> => {
         throw make();
      };

      it.each([
         // Refused, 400: a 4xx but 408 and 429, a 400 (GCS's ExpiredToken) included.
         ["a 404", answering(404), 400],
         ["a 403", answering(403), 400],
         ["a 400, ExpiredToken", answering(400), 400],
         ["an unresolvable host", failing(() => coded("ENOTFOUND")), 400],
         [
            "a forbidden address",
            failing(() => coded("ERR_ADDRESS_FORBIDDEN")),
            400,
         ],
         [
            "a redirect to http",
            async () =>
               new Response(null, {
                  status: 302,
                  headers: { location: "http://insecure.example.test/m.json" },
               }),
            400,
         ],
         // Unreachable, 503.
         ["a 408", answering(408), 503],
         ["a 429", answering(429), 503],
         ["a 500", answering(500), 503],
         ["a 503", answering(503), 503],
         ["a reset", failing(reset), 503],
         ["an expired certificate", failing(cert), 503],
      ])(
         "%s answers %i MANIFEST_UNAVAILABLE, naming no upstream status",
         async (_label, scripted, status) => {
            await publish();
            const real = MANIFEST_HTTPS_FOR_TESTS.fetch;
            MANIFEST_HTTPS_FOR_TESTS.fetch = scripted;
            try {
               const error = await versionController
                  .setManifest(ENV_NAME, PKG, "1.0.0", {
                     manifestLocation: `${SIGNED_ORIGIN}/manifest.json?sig=${SIGNATURE}`,
                  })
                  .catch((err: unknown) => err as Error);
               const answer = internalErrorToHttpError(error as Error, {
                  log: false,
               });
               expect(answer.status).toBe(status);
               expect(answer.json).toMatchObject({
                  reason: "MANIFEST_UNAVAILABLE",
               });
               expect((error as Error).message).not.toMatch(
                  /\b[45]\d\d\b|ECONN|CERT_/,
               );
               expect((error as Error).message).not.toContain(SIGNATURE);
            } finally {
               MANIFEST_HTTPS_FOR_TESTS.fetch = real;
            }
         },
      );
   });

   it("fails a body that is no zip cleanly, naming the location without its query", async () => {
      const error = await controller
         .addPackage(ENV_NAME, {
            name: PKG,
            location: `${SIGNED_ORIGIN}/page.zip?sig=${SIGNATURE}`,
         })
         .catch((err: unknown) => err as Error);
      expect((error as Error).message).toContain(`${SIGNED_ORIGIN}/page.zip`);
      expect((error as Error).message).not.toContain(SIGNATURE);
      expect(await repo.listVersions(ENV_ID, PKG)).toEqual([]);
      expect(logText()).not.toContain(SIGNATURE);
   });
});
