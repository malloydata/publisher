// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * destinationTableExists never throws: a destination session that cannot be
 * opened answers "unknown". That failure is logged with its code, so an
 * unchecked table in a reclaim or an unarchive re-check says why; a session
 * interrupted at the deadline is not, since the caller reports the timeout.
 */

import { describe, expect, it, spyOn } from "bun:test";
import type { ApiConnection } from "../../package/model";
import { logger } from "../../../logger";
import * as buildSession from "./materialization_build_session";
import { destinationTableExists } from "./table_site";

const context = {
   destinationFor: () => ({ name: "lake", type: "ducklake" }) as ApiConnection,
   environmentPath: "/nonexistent",
};

const MESSAGE =
   "Could not probe a storage destination's table: whether it exists is unknown";

describe("destinationTableExists", () => {
   it("logs the code of a session that could not be opened, and answers unknown", async () => {
      const failed = Object.assign(new Error("secret path /x/y"), {
         code: "ECONNREFUSED",
      });
      const open = spyOn(
         buildSession,
         "withDestinationSession",
      ).mockImplementation(async () => {
         throw failed;
      });
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const exists = await destinationTableExists(
            context,
            "lake",
            "orders__g1",
            async () => true,
         );
         expect(exists).toBeUndefined();
         const call = warn.mock.calls.find((c) => String(c[0]) === MESSAGE);
         expect((call as unknown[] | undefined)?.[1]).toEqual({
            storageDestinationName: "lake",
            physicalTableName: "orders__g1",
            code: "ECONNREFUSED",
         });
      } finally {
         open.mockRestore();
         warn.mockRestore();
      }
   });

   it("does not log the interrupted session of a probe past its deadline", async () => {
      const open = spyOn(
         buildSession,
         "withDestinationSession",
      ).mockImplementation(
         (_d, options: { signal?: AbortSignal }) =>
            new Promise((_resolve, reject) => {
               options.signal?.addEventListener("abort", () =>
                  reject(new Error("interrupted")),
               );
            }),
      );
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const exists = await destinationTableExists(
            context,
            "lake",
            "orders__g1",
            async () => true,
            20,
         );
         expect(exists).toBeUndefined();
         // The rejection lands after the race settles.
         await new Promise((r) => setTimeout(r, 10));
         expect(
            warn.mock.calls.some((c) => String(c[0]) === MESSAGE),
         ).toBeFalse();
      } finally {
         open.mockRestore();
         warn.mockRestore();
      }
   });
});
