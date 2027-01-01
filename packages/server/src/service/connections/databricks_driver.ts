// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DatabricksConnection } from "@malloydata/db-databricks";
import * as https from "https";
import { createRequire } from "module";
import { ConnectionError } from "../../errors";

/**
 * The Databricks driver Malloy's connection uses, its HTTPS agents set to
 * check the server's certificate.
 *
 * `@malloydata/db-databricks` pins the driver, and an npm install takes the
 * pinned one whatever this repository's lockfile, `resolutions` or `patches/`
 * say, so the setting is made here, at run time. Every request the driver
 * makes for a connection (sign-in, statements, result files) takes its agent
 * from `getAgent`. This can go once Malloy pins a driver from 2.4.0 on.
 *
 * The driver is loaded from the connector's own place in `node_modules`, so
 * this is the connector's copy even where an install holds two.
 */
export const databricksDriver = createRequire(
   createRequire(import.meta.url).resolve("@malloydata/db-databricks"),
)("@databricks/sql") as typeof import("@databricks/sql");

/** The refusal of a connection whose certificate check cannot be set. */
function refusal(problem: string): ConnectionError {
   return new ConnectionError(
      `Databricks connections are refused: ${problem}, so Publisher cannot make the installed @databricks/sql driver check the server's certificate.`,
      { callerSafe: true },
   );
}

/**
 * Makes every HTTPS agent the driver's `HttpConnection` hands out check the
 * server's certificate. A driver this cannot be done to has its connections
 * refused before anything is sent. It never throws itself, so such a driver
 * does not stop a server that uses no Databricks connection from starting.
 *
 * The refusal is on `DBSQLClient.connect`, which both paths to a workspace
 * open with: Malloy's `DatabricksConnection`, and the session an extract's
 * build reads on (materialization/run/databricks_build_session.ts). The
 * connector's `runRawSQL`, which its every statement goes through, is refused
 * too: it rewraps an error from `connect`, and the caller would lose the
 * message.
 *
 * The driver's `proxy` option is passed by neither path; passing it needs its
 * agent set here too.
 */
export function checkServerCertificates(
   driver: typeof databricksDriver,
   connector: { prototype: object },
): void {
   // Optional, as a later driver may not have them.
   const prototype = driver.connections?.HttpConnection?.prototype;
   const driverAgent = prototype?.getAgent;
   if (typeof driverAgent !== "function") {
      const refuse = async () => {
         throw refusal("the driver has no HttpConnection.getAgent");
      };
      // A driver with no client either has nothing to connect with.
      if (driver.DBSQLClient) driver.DBSQLClient.prototype.connect = refuse;
      Object.assign(connector.prototype, { runRawSQL: refuse });
      return;
   }
   prototype.getAgent = async function (
      ...args: Parameters<typeof driverAgent>
   ) {
      const agent = await driverAgent.apply(this, args);
      if (agent instanceof https.Agent) {
         agent.options.rejectUnauthorized = true;
         return agent;
      }
      const { options } = this as unknown as {
         options: { https?: boolean; proxy?: unknown };
      };
      if (options.https && options.proxy === undefined) {
         throw refusal(
            "the driver made no https.Agent for an HTTPS connection",
         );
      }
      return agent;
   };
}

checkServerCertificates(databricksDriver, DatabricksConnection);
