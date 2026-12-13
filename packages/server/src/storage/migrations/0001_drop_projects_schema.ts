// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.0.196 (#696): projects became environments.
//
// A store from 0.0.195 or earlier holds `projects` and child tables keyed on
// `project_id`. CREATE TABLE IF NOT EXISTS would leave those children as they
// are, and the first query on `environment_id` would fail, so they are
// dropped, children first: operators re-create environments and packages
// through the API. Only a store with `projects` and no `environments` is one,
// and only in publisher.db: a Postgres catalog's schema may hold another
// application's `projects`, `packages` and `connections`.

import { logger } from "../../logger";
import { tableExists } from "./introspect";
import type { Migration } from "./migration";

export const dropProjectsSchema: Migration = {
   id: 1,
   name: "drop_projects_schema",
   compatibleWithPrior: true,
   embeddedOnly: true,
   statements: [
      "DROP TABLE IF EXISTS build_manifests",
      "DROP TABLE IF EXISTS materializations",
      "DROP TABLE IF EXISTS packages",
      "DROP TABLE IF EXISTS connections",
      "DROP TABLE IF EXISTS projects",
   ],
   run: async (tx, applyStatements) => {
      if (
         (await tableExists(tx, "environments")) ||
         !(await tableExists(tx, "projects"))
      ) {
         return;
      }
      logger.warn(
         "Detected legacy 'projects' schema. Dropping legacy tables; existing environments/packages/connections/materializations data will be lost. Re-create them via the API after upgrade.",
      );
      await applyStatements();
   },
};
