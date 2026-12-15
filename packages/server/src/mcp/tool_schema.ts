// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { StandardSchemaWithJSON } from "@modelcontextprotocol/server";
import { toJsonSchemaCompat } from "@modelcontextprotocol/sdk/server/zod-json-schema-compat.js";
import { z } from "zod/v3";

/** Keep the existing Zod validation and tool schemas when serving through SDK v2. */
export function toolInputSchema(
   shape: z.ZodRawShape,
): StandardSchemaWithJSON & { shape: z.ZodRawShape } {
   const schema = z.object(shape);
   const json = () =>
      toJsonSchemaCompat(schema, {
         strictUnions: true,
         pipeStrategy: "input",
      });
   return {
      shape,
      "~standard": {
         ...schema["~standard"],
         jsonSchema: { input: json, output: json },
      },
   };
}
