// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import type { PackageMaterialization } from "../materialization";
import type { Package } from "../package/package";
import { valueInPackageFolder } from "../core/compile_root";

type ApiPackageStatusEntry = components["schemas"]["PackageStatusEntry"];
type ApiPackageServingState = components["schemas"]["PackageServingState"];

/**
 * A loaded copy's extract targets as this replica serves them, for its
 * `/status` entry (`extracts`); nothing when it is not loaded or declares
 * none. Reporting only: one that cannot be read is logged, never fails the
 * poll.
 */
export function extractStatusesOf(pkg: Package | undefined): {
   extracts?: ApiPackageStatusEntry["extracts"];
} {
   if (!pkg) return {};
   try {
      const extracts = pkg.extractStatusesNow();
      return extracts ? { extracts } : {};
   } catch (error) {
      logger.warn("Could not read the package's extract states", {
         packageName: pkg.getPackageName(),
         code: errorCodeOf(error),
      });
      return {};
   }
}

/**
 * A loaded copy's materialization digest, for its `/status` entry; nothing
 * when it is not loaded or materializes nothing. Reporting only: one that
 * cannot be computed is logged, never fails the poll.
 */
export function materializationDigestOf(pkg: Package | undefined): {
   materializationDigest?: ApiPackageStatusEntry["materializationDigest"];
} {
   if (!pkg) return {};
   try {
      const digest = pkg.materialization().materializationDigest();
      return digest ? { materializationDigest: digest } : {};
   } catch (error) {
      logger.warn("Could not compute the materialization digest", {
         packageName: pkg.getPackageName(),
         code: errorCodeOf(error),
      });
      return {};
   }
}

/**
 * A loaded package's serve verdicts and materialization summary, for its
 * serving state; nothing when it is not loaded or materializes nothing.
 */
export function servingVerdicts(pkg: Package | undefined): {
   serveVerdicts?: ReturnType<PackageMaterialization["serveVerdicts"]>;
   materializationSummary?: ApiPackageServingState["materializationSummary"];
} {
   if (!pkg) return {};
   try {
      const mz = pkg.materialization();
      // One verdict pass, read by both.
      const verdicts = mz.serveVerdicts();
      const summary = mz.servingSummary(verdicts);
      return {
         ...(verdicts.length > 0 && {
            serveVerdicts: valueInPackageFolder(verdicts, pkg.getPackagePath()),
         }),
         ...(summary && { materializationSummary: summary }),
      };
   } catch (error) {
      logger.warn("Could not compute serve verdicts", {
         packageName: pkg.getPackageName(),
         code: errorCodeOf(error),
      });
      return {};
   }
}
