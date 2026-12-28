// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { NextFunction, Request, Response } from "express";
import { API_PREFIX } from "../constants";
import { internalErrorToHttpError, ServerStartingError } from "../errors";
import { isStarting } from "../starting";

const STATUS = `${API_PREFIX}/status`;

/**
 * 503 `SERVER_STARTING` for the API and the data apps until the start is done.
 * `/status` answers, and so do the Console's own files, which are no part of either.
 */
export function startingGuard(
   req: Request,
   res: Response,
   next: NextFunction,
): void {
   const path = `${req.baseUrl}${req.path}`.replace(/\/$/, "");
   const guarded =
      path.startsWith("/api/") || path.startsWith("/environments/");
   if (!isStarting() || !guarded || path === STATUS) return next();
   // Not logged as a failure: a client that polls would fill the log.
   const { status, json, headers } = internalErrorToHttpError(
      new ServerStartingError(),
   );
   res.set(headers).status(status).json(json);
}
