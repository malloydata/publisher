// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { Model } from "../service/package/model";

type CreateArguments = Parameters<typeof Model.create>;

interface ModelFromFile extends NonNullable<CreateArguments[4]> {
   packageName: string;
   packagePath: string;
   modelPath: string;
   /** The connections the model reads through. */
   connections: CreateArguments[3];
}

/**
 * One model file of the package at `packagePath`, compiled in this process:
 * for a spec that needs a model and no served package.
 */
export function modelFromFile({
   packageName,
   packagePath,
   modelPath,
   connections,
   ...options
}: ModelFromFile): Promise<Model> {
   return Model.create(
      packageName,
      packagePath,
      modelPath,
      connections,
      options,
   );
}
