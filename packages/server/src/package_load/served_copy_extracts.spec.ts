// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A served copy compiles the package's files as the package does: a file
 * holding an extract note the load did not bind is refused, on the load
 * worker and inline, however the copy's model reached it (here, through the
 * package's realpath), so the copy never answers its target live.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { UnconfiguredConnectionError } from "../errors";
import { ExtractBinder } from "../service/extracts/extract_binding";
import { snapshotsChanging } from "../service/materialization/run/extract_catalog";
import { servedCopyConfig } from "../service/materialization/serve/served_copy_config";
import { packageFiles } from "../service/materialization/text/package_files";
import { overlayKeyOfPath } from "../service/overlay_key";
import { PackageLoadPool } from "./package_load_pool";
import { compileServedCopyOnWorker } from "./served_copy_compile";

const REFUSED =
   "i.txt: [extract-invalid] declares an extract the package's load did not bind";

describe("a served copy's pass over a file holding an unbound extract note", () => {
   let pool: PackageLoadPool;
   let realDir: string;
   let linkDir: string;
   let duckdb: DuckDBConnection;
   let copyConfig: MalloyConfig;
   let files: Map<string, string>;

   beforeAll(async () => {
      realDir = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "publisher-scx-")),
      );
      linkDir = `${realDir}-link`;
      fs.symlinkSync(realDir, linkDir);
      fs.writeFileSync(path.join(realDir, "publisher.json"), '{"name":"p"}');
      fs.writeFileSync(
         path.join(realDir, "i.txt"),
         `#(extract) into="credible.x"\nquery: q is duckdb.sql("SELECT 1 AS a") -> { select: * }\n`,
      );
      const model = `import "${path.join(realDir, "i.txt")}"\nsource: t is q\n`;
      fs.writeFileSync(path.join(realDir, "m.malloy"), model);
      files = new Map([
         [overlayKeyOfPath(path.join(linkDir, "m.malloy")), model],
      ]);

      duckdb = new DuckDBConnection("duckdb", ":memory:");
      const packageConfig = new MalloyConfig({ connections: {} });
      packageConfig.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
      new ExtractBinder(
         { packageName: "p", packagePath: linkDir },
         {
            environmentName: "e",
            snapshotsChanging,
            destinations: () => [],
            destinationConfig: () => packageConfig,
         },
         async (name) => {
            if (name === "duckdb") return duckdb;
            throw new UnconfiguredConnectionError(name ?? "");
         },
      ).register(packageConfig);
      copyConfig = servedCopyConfig(
         packageConfig,
         new MalloyConfig({ connections: {} }),
         new Set(),
      );

      // A worker ready and idle: a served copy is taken by no other.
      pool = new PackageLoadPool(1);
      await pool
         .loadPackage({
            packagePath: linkDir,
            packageName: "p",
            environmentName: "e",
            malloyConfig: new MalloyConfig({ connections: {} }),
            defaultConnectionName: "duckdb",
         })
         .catch(() => undefined);
   });

   afterAll(async () => {
      await pool.shutdown();
      await duckdb.close();
      fs.rmSync(linkDir, { force: true });
      fs.rmSync(realDir, { recursive: true, force: true });
   });

   it("is refused on the load worker", async () => {
      const failure = await compileServedCopyOnWorker(pool, {
         packagePath: linkDir,
         modelPath: "m.malloy",
         config: copyConfig,
         files,
      }).then(
         (compiled) => compiled,
         (error: unknown) => error,
      );
      expect(failure).toBeInstanceOf(Error);
      expect((failure as Error).message).toContain(REFUSED);
   });

   it("is refused inline", async () => {
      const failure = await packageFiles(linkDir, "m.malloy", copyConfig)
         .loadModel(files)
         .then((loaded) => loaded.materializer.getModel())
         .then(
            () => undefined,
            (error: unknown) => error,
         );
      expect(failure).toBeInstanceOf(Error);
      expect((failure as Error).message).toContain(
         "i.txt: [extract-invalid] declares an extract the package's load did not bind",
      );
   });
});
