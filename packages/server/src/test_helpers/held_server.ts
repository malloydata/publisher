// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A {@link contractServer} that holds its version, as a started server does. */

import { unloadVersion } from "./unload_version";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { VersionMaker } from "../service/compile/saves/version_maker";
import { PackageLoadPool } from "../service/package/load/package_load_pool";
import { bindAtStart } from "../service/start/bind_at_start";
import type { StartingEnvironment } from "../service/environment/environment";
import { HeldVersions } from "../service/start/held_versions";
import { startVersions } from "../service/start/start_versions";
import { type ContractServer, contractServer } from "./contract_server";
import { checksOver, modelsIn } from "./held_checks";

type MakeSaves = PackageLoadPool["makeSaves"];

export interface HeldServer {
   readonly server: ContractServer;
   readonly held: HeldVersions;
   /**
    * Holds what a start of the server finds, in place of what is held, and answers
    * how many versions it compiled. Without `captures`, what has no contract waits.
    */
   restart(how?: { captures: boolean }): Promise<number>;
   /** Where its saves are, for a spec's own files too. */
   readonly directory: string;
   close(): Promise<void>;
}

export async function heldServer(
   /** Stands before the pool's own. */
   around: (makeSaves: MakeSaves) => MakeSaves = (makeSaves) => makeSaves,
   /** What the versions held are told of their environment, in place of its own. */
   told: () => Partial<StartingEnvironment> = () => ({}),
   connections?: Parameters<typeof contractServer>[0],
   /** Of the saves of another server, which removes it. */
   sharedDirectory?: string,
): Promise<HeldServer> {
   const directory =
      sharedDirectory ?? fs.mkdtempSync(path.join(os.tmpdir(), "held-server-"));
   const pool = new PackageLoadPool(1);
   const server = await contractServer(connections);
   const { held: real } = await checksOver(server.environment)();
   const checks: typeof real = {
      ...real,
      // The checks see the environment's own settings, which say nothing of where the
      // names of a version lead that is made over the connections of `told`.
      hold: (version, contract, { compiledFor, ...rest } = {}) =>
         real.hold(version, contract, {
            ...rest,
            ...(told().connections ? {} : { compiledFor }),
         }),
   };
   const saves = { makeSaves: around((request) => pool.makeSaves(request)) };
   const maker = new VersionMaker(saves);
   const held = new HeldVersions({
      models: modelsIn(directory),
      directory,
      maker,
      pool: saves,
      bind: bindAtStart,
      checks: () => checks,
      inStore: async () => undefined,
      environment: () => ({ ...server.environment.atStart(), ...told() }),
   });
   server.environment.setVersionHolder(held);
   return {
      server,
      held,
      directory,
      async restart({ captures } = { captures: true }) {
         for (const { environmentName, row } of held.all()) {
            const { packageName, versionId } = row;
            held.release({ environmentName, packageName, versionId });
            unloadVersion(server.environment, packageName, versionId);
         }
         const { started } = await startVersions({
            hold: checks.hold,
            environments: [{ ...server.environment.atStart(), ...told() }],
            inStore: undefined,
            directory,
            maker,
            workers: 1,
            bind: bindAtStart,
            progress: () => {},
         });
         for (const version of started) held.hold(version);
         if (captures) await held.captureWaiting();
         return started.filter(
            (each) => each.state === "loaded" && each.isCompiled,
         ).length;
      },
      async close() {
         held.stop();
         await server.close();
         await pool.shutdown();
         if (!sharedDirectory) {
            fs.rmSync(directory, { recursive: true, force: true });
         }
      },
   };
}
