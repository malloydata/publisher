// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it, mock, spyOn } from "bun:test";
import sinon from "sinon";

import { ModelController } from "./controller/model.controller";
import {
   internalErrorToHttpError,
   NotQueryableError,
   PackageNotFoundError,
} from "./errors";
import { logger } from "./logger";
import { classifyToolError } from "./mcp/handler_utils";
import type { PackageLookup } from "./service/server_root/environment_ports";
import { fakeOf } from "./test_helpers/store_fakes";

/** An EACCES as Node raises it, wrapped the way a package lookup wraps it. */
function wrappedAccessFailure(): Error {
   const errno = Object.assign(
      new Error("EACCES: permission denied, open '/srv/env/pkg/model.malloy'"),
      { code: "EACCES", syscall: "open", path: "/srv/env/pkg/model.malloy" },
   );
   return new PackageNotFoundError("Package pkg not found", { cause: errno });
}

/** Every transport answers an error from the one error table. */
describe("REST and MCP answer from the same error table", () => {
   afterEach(() => {
      sinon.restore();
      mock.restore();
   });

   it("a refused filesystem access is named on MCP too, not dressed as a missing resource", () => {
      spyOn(logger, "warn").mockImplementation(() => logger);
      const error = wrappedAccessFailure();
      const rest = internalErrorToHttpError(error, { log: false });
      expect(rest.status).toBe(500);
      expect(rest.json.message).toContain("cannot access a path");

      const mcp = classifyToolError("getPackage", "env/pkg", error);
      expect(mcp.message).not.toContain("Resource not found");
      expect(mcp.message).toContain(rest.json.message);
   });

   it("an unrecognized error's text is withheld on MCP, as on REST", () => {
      const errorLog = spyOn(logger, "error").mockImplementation(() => logger);
      const error = new Error("open /srv/private/secret.json failed");
      const rest = internalErrorToHttpError(error, { log: false });
      expect(rest.json.message).not.toContain("/srv/private");

      const mcp = classifyToolError("listPackages", "env", error);
      expect(mcp.message).not.toContain("/srv/private");
      expect(mcp.message).toContain(rest.json.message);
      // Withheld from the answer, so it is logged.
      expect(errorLog).toHaveBeenCalled();
   });

   it("the model read answers an absent model as it answers a hidden one", async () => {
      const hiddenModel = {
         getType: () => "model" as const,
         assertFileOnSurface: () => {
            throw new NotQueryableError('No queryable model "hidden.malloy".');
         },
      };
      const fakePackage = {
         getModel: (path: string) =>
            path === "hidden.malloy" ? hiddenModel : undefined,
      };
      const store = fakeOf<PackageLookup>({
         getEnvironment: sinon.stub().resolves({
            getPackage: sinon.stub().resolves(fakePackage),
         }),
      });
      const controller = new ModelController(store);
      const answer = async (path: string) => {
         const error = await controller.getModel("env", "pkg", path).then(
            () => undefined,
            (e: Error) => e,
         );
         const http = internalErrorToHttpError(error!, { log: false });
         return {
            status: http.status,
            message: http.json.message.replace(path, "<path>"),
         };
      };
      const hidden = await answer("hidden.malloy");
      const absent = await answer("absent.malloy");
      expect(hidden.status).toBe(404);
      expect(absent).toEqual(hidden);
   });
});
