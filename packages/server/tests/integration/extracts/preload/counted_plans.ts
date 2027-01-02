// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only: counts the extract plans a server makes. Preloaded by
 * extract_origin_changed.integration.spec.ts; nothing here loads in another
 * server. A line for the package goes to `COUNTED_PLANS_FILE` for each, and
 * each waits while `<COUNTED_PLANS_FILE>.hold` is there, and fails while
 * `<COUNTED_PLANS_FILE>.fail` is.
 */

import { AsyncLocalStorage } from "async_hooks";
import fs from "fs";
import { ExtractBinder } from "../../../../src/service/extracts/extract_binding";

/** A plan may call itself to open its operation: that is not another plan. */
const inPlan = new AsyncLocalStorage<true>();
const plan = ExtractBinder.prototype.planExtracts;

ExtractBinder.prototype.planExtracts = function (this: ExtractBinder) {
   if (inPlan.getStore()) return plan.call(this);
   const { pkg } = this as unknown as { pkg: { packageName: string } };
   fs.appendFileSync(process.env.COUNTED_PLANS_FILE!, `${pkg.packageName}\n`);
   if (fs.existsSync(`${process.env.COUNTED_PLANS_FILE}.fail`)) {
      return Promise.reject(new Error("The plan fails."));
   }
   return inPlan.run(true, async () => {
      while (fs.existsSync(`${process.env.COUNTED_PLANS_FILE}.hold`)) {
         await Bun.sleep(50);
      }
      return plan.call(this);
   });
};
