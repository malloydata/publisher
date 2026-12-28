// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Texts with `secret` written into them, one for each form that `hasCredential`
 * finds. Whatever it finds, `redactSecrets` has to mask, so the specs of both
 * read this list: a new form goes here.
 */
export const textsWithCredential = (secret: string): string[] => [
   `https://b.s3.amazonaws.com/a?X-Amz-Credential=c&X-Amz-Signature=${secret}`,
   `https://b.s3.amazonaws.com/a?AWSAccessKeyId=x&Expires=1&Signature=${secret}`,
   `SELECT * FROM 'https://storage.googleapis.com/b/a?X-Goog-Signature=${secret}'`,
   `SELECT * FROM 'https://storage.googleapis.com/b/a?GoogleAccessId=x&Expires=1&Signature=${secret}'`,
   `SELECT * FROM 'https://a.blob.core.windows.net/c/f?sig=${secret}&sv=2022'`,
   `https://u:${secret}@h.example/a.parquet`,
   `SELECT * FROM postgres_scan('postgres://u:${secret}@h/db', 's', 't')`,
   `SELECT * FROM postgres_scan('host=h user=u password=${secret}', 's', 't')`,
   `SELECT * FROM postgres_scan('host=h password=''${secret}''', 's', 't')`,
   `SELECT 'Server=h;Pwd=${secret}' AS a`,
   `SELECT 'host=h password=Pa$$${secret}' AS a`,
   `-- don't\nSELECT 'host=h password=${secret}' AS a`,
   `SELECT * FROM postgres_scan($$host=h password=${secret}$$, 's', 't')`,
];
