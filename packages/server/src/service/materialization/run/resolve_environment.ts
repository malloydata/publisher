// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Resolves an environment's name to its stored id for the materialization
 * services in run/. Its surface is resolveEnvironmentId; it reads the resource
 * repository and writes nothing. A name with no stored environment is
 * refused with EnvironmentNotFoundError.
 */

import { EnvironmentNotFoundError } from "../../../errors";
import { ResourceRepository } from "../../../storage/DatabaseInterface";

export async function resolveEnvironmentId(
   repository: Pick<ResourceRepository, "getEnvironmentByName">,
   environmentName: string,
): Promise<string> {
   const dbEnvironment = await repository.getEnvironmentByName(environmentName);
   if (!dbEnvironment) {
      throw new EnvironmentNotFoundError(
         `Environment '${environmentName}' not found`,
      );
   }
   return dbEnvironment.id;
}
