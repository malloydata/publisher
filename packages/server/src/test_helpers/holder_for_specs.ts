// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What holds the packages of an environment that a spec makes by itself (see held_by_default.ts). */

import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { VersionMaker } from "../service/compile/saves/version_maker";
import type {
   Environment,
   VersionHolder,
} from "../service/environment/environment";
import type { Package } from "../service/package/package";
import { getPackageLoadPool } from "../service/package/load/package_load_pool";
import { bindAtStart } from "../service/start/bind_at_start";
import { HeldVersions } from "../service/start/held_versions";
import type { HeldChecks } from "../service/start/live_checks";
import { checksOver, modelsIn, NO_CHECKS } from "./held_checks";

/** Each environment that was given a holder here. */
const held = new Set<Environment>();

/** The one whose copy `pkg` is, if this file gave it its holder. */
export const environmentOf = (pkg: Package): Environment | undefined =>
   [...held].find((environment) =>
      (
         environment as unknown as { recordsOf: WeakMap<Package, unknown> }
      ).recordsOf.has(pkg),
   );

const checksOf = new WeakMap<Environment, HeldChecks>();

/** Has the inputs of what `environment` holds be checked, as a server does. Call it before the first load. */
export async function checkInputs(environment: Environment): Promise<void> {
   checksOf.set(environment, (await checksOver(environment)()).held);
}

/** A spec that gave its environment a store, and no more, has its contracts kept there, as a server does. */
function keepContracts(environment: Environment): void {
   const own = environment as unknown as {
      contractStore?: unknown;
      packageLists?: object;
   };
   if (own.packageLists && "getVersionContract" in own.packageLists) {
      own.contractStore ??= own.packageLists;
   }
}

export function holderForSpecs(environment: Environment): VersionHolder {
   held.add(environment);
   keepContracts(environment);
   const directory = fs.mkdtempSync(path.join(os.tmpdir(), "held-by-default-"));
   process.once("exit", () =>
      fs.rmSync(directory, { recursive: true, force: true }),
   );
   // The pool is asked for at each load: a spec can end one and make another.
   const pool: Pick<ReturnType<typeof getPackageLoadPool>, "makeSaves"> = {
      makeSaves: (request) => getPackageLoadPool().makeSaves(request),
   };
   return new HeldVersions({
      models: modelsIn(directory),
      directory,
      maker: new VersionMaker(pool),
      pool,
      bind: bindAtStart,
      checks: () => checksOf.get(environment) ?? NO_CHECKS,
      inStore: async () => undefined,
      environment: () => {
         keepContracts(environment);
         return environment.atStart();
      },
   });
}
