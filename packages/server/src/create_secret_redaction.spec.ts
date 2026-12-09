// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { redactSecrets } from "./redaction";

/**
 * A `CREATE SECRET` or `ATTACH` statement carries its credentials as bare
 * options (`SECRET 'x'`), which no `name=value` shape matches. Quoted as
 * sent in a finding's `detail`, each is masked.
 */
describe("a credential statement's option values", () => {
   const CASES: [string, string][] = [
      [
         "connection: d; query: CREATE OR REPLACE SECRET s3 (TYPE s3, KEY_ID 'AKIAEXAMPLE', SECRET 'wJalr/K7MDENG', SESSION_TOKEN 'FwoGZX', REGION 'us-east-1'); error: boom",
         "connection: d; query: CREATE OR REPLACE SECRET s3 (TYPE s3, KEY_ID '***', SECRET '***', SESSION_TOKEN '***', REGION 'us-east-1'); error: boom",
      ],
      [
         'CREATE PERSISTENT SECRET gcs (TYPE gcs, KEY_ID "id", SECRET "it\'s ) a secret")',
         "CREATE PERSISTENT SECRET gcs (TYPE gcs, KEY_ID '***', SECRET '***')",
      ],
      [
         "create secret az (type azure, connection_string 'DefaultEndpointsProtocol=https;AccountKey=abc')",
         "create secret az (type azure, connection_string '***')",
      ],
      [
         "ATTACH 'dbname=lake host=h' AS pg (TYPE postgres, PASSWORD 'p''w0rd')",
         "ATTACH 'dbname=lake host=h' AS pg (TYPE postgres, PASSWORD '***')",
      ],
      [
         "CREATE SECRET s (TYPE s3, KEY_ID'AKIA', SECRET'wJal')",
         "CREATE SECRET s (TYPE s3, KEY_ID'***', SECRET'***')",
      ],
      [
         "CREATE SECRET s (TYPE s3, SECRET E'ab\\'TAIL', REGION 'us')",
         "CREATE SECRET s (TYPE s3, SECRET '***', REGION 'us')",
      ],
      [
         "ATTACH 'x' AS pg (TYPE postgres, PASSWORD e'p\\\\w')",
         "ATTACH 'x' AS pg (TYPE postgres, PASSWORD '***')",
      ],
   ];

   for (const [text, masked] of CASES) {
      it(text.slice(0, 60), () => {
         expect(redactSecrets(text, "operator")).toBe(masked);
         expect(redactSecrets(text)).toBe(masked);
      });
   }

   it("masks only an option's own value, never another literal after the statement", () => {
      expect(
         redactSecrets(
            "ATTACH 'x' AS pg (TYPE postgres, PASSWORD 'pw'); SELECT 'secret' AS kind, 'Token''s' AS t",
            "operator",
         ),
      ).toBe(
         "ATTACH 'x' AS pg (TYPE postgres, PASSWORD '***'); SELECT 'secret' AS kind, 'Token''s' AS t",
      );
   });

   it("leaves a word that only reads like an option alone outside such a statement", () => {
      const prose = "could not find secret 'my_secret' for the scope";
      expect(redactSecrets(prose, "operator")).toBe(prose);
   });
});
