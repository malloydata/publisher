// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Nothing says what a run is to build, for a cause outside the package's text: the
 * load worker stopped, say. The run fails before it writes, so the tables that
 * answer now stay. `isForNow`: the same run can succeed later. The message is for
 * callers.
 */
export class RunNotPlannedError extends Error {
   readonly isForNow: boolean;

   constructor(
      why: string,
      { cause, isForNow = false }: { cause?: unknown; isForNow?: boolean } = {},
   ) {
      super(
         `${why} Nothing was built, and the tables built before stay as they are.${isForNow ? " Run it again." : ""}`,
         { cause },
      );
      this.name = "RunNotPlannedError";
      this.isForNow = isForNow;
   }
}
