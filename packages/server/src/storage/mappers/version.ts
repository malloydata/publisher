// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A version record as v0's API answers it: the one place a version record
// becomes its wire shape (docs/publisher-v1.md, step 3: "storage/mappers/*,
// at the controller edge only").

import type { components } from "../../api";
import { API_PREFIX } from "../../constants";
import type { Version } from "../DatabaseInterface";

type ApiPackageVersion = components["schemas"]["PackageVersion"];

export function toApiVersion(
   environmentName: string,
   v: Version,
   latest: string | null,
): ApiPackageVersion {
   return {
      resource: `${API_PREFIX}/environments/${environmentName}/packages/${v.packageName}/versions/${encodeURIComponent(v.versionId)}`,
      packageName: v.packageName,
      id: v.versionId,
      latest: v.versionId === latest,
      archived: v.archived,
      archivedAt: v.archivedAt?.toISOString() ?? null,
      promotedAt: v.promotedAt?.toISOString() ?? null,
      demotedAt: v.demotedAt?.toISOString() ?? null,
      ...(v.description !== null ? { description: v.description } : {}),
      ...(v.sourceLocation !== null ? { location: v.sourceLocation } : {}),
      contentHash: v.contentHash,
      manifestLocation: v.manifestPath,
      gitCommitSha: v.gitCommitSha,
      gitRef: v.gitRef,
      createdAt: v.createdAt.toISOString(),
      updatedAt: v.updatedAt.toISOString(),
   };
}
