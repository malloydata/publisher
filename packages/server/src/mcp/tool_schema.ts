// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { StandardSchemaWithJSON } from "@modelcontextprotocol/server";
// Keeps @modelcontextprotocol/sdk as a runtime dependency of @malloy-publisher/server
// (not only a test dependency) so v1 tool JSON Schemas stay identical.
import { toJsonSchemaCompat } from "@modelcontextprotocol/sdk/server/zod-json-schema-compat.js";
import { z } from "zod/v3";

/** Keep the existing Zod validation and tool schemas when serving through SDK v2. */
export function toolInputSchema(
   shape: z.ZodRawShape,
): StandardSchemaWithJSON & { shape: z.ZodRawShape } {
   const schema = z.object(shape);
   // The v1 tool list permits extra properties for tools with no arguments.
   const json = () =>
      Object.keys(shape).length === 0
         ? {
              type: "object",
              properties: {},
              $schema: "http://json-schema.org/draft-07/schema#",
           }
         : toJsonSchemaCompat(schema, {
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
