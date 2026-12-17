// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build on a managed DuckLake connection whose `destinationSchema` names a
 * schema its catalog lacks is refused in the words of what it is, a managed
 * connection, never as a storage destination.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { withManagedBuildSession } from "./managed_build";

describe.skipIf(process.platform === "win32")(
   "a managed connection's missing destinationSchema",
   () => {
      let lake: FileLake;

      beforeAll(async () => {
         lake = await fileLake("lake");
      }, 60_000);

      afterAll(() => lake?.restore());

      it("names the managed connection, not a storage destination", async () => {
         let refused: unknown;
         try {
            await withManagedBuildSession(
               {
                  connection: {
                     ...lake.destination,
                     managed: true,
                     ducklakeConnection: {
                        ...lake.destination.ducklakeConnection!,
                        destinationSchema: "nowhere",
                     },
                  },
                  environmentPath: lake.environmentPath,
                  sourceName: "s",
                  physicalTableName: "s_t",
                  buildSQL: "SELECT 1 AS a",
               },
               async () => undefined,
            );
         } catch (error) {
            refused = error;
         }
         const message = (refused as Error | undefined)?.message ?? "";
         expect(message).toContain(
            "Managed connection 'lake' declares destinationSchema 'nowhere', but its catalog has no schema by that name",
         );
         expect(message).not.toContain("Storage destination");
      }, 60_000);
   },
);
