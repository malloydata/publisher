// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A Snowflake connection that answers from snowflake-sdk's own value
 * conversions instead of a warehouse, for specs that have no credentials.
 *
 * {@link driverValue} is the value the driver hands back for one raw wire
 * value: its `Column` converts it exactly as a statement's result does,
 * under the statement parameters a session carries (the connector pins the
 * NTZ and LTZ formats; TIMESTAMP_TZ falls back to the account's
 * `TIMESTAMP_OUTPUT_FORMAT`).
 */

import { createRequire } from "node:module";
import { PublisherSnowflakeConnection } from "../service/connections/snowflake_connection";

// snowflake-sdk is the connector's dependency, not ours: resolve it from there.
const sdkRequire = createRequire(
   createRequire(require.resolve("@malloydata/db-snowflake")).resolve(
      "snowflake-sdk",
   ),
);
// snowflake-sdk 3.x takes one options object and names the getter
// `_getRowValue`; build it as the SDK's own result does (result.js).
const SdkColumn = sdkRequire(
   "./lib/connection/result/column",
) as new (options: {
   columnMetadata: Record<string, unknown>;
   index: number;
   statementParameters: Record<string, unknown>;
   resultVersion: string;
   onPrecisionLoss: () => void;
   onNonJsonCompliantVariant: () => void;
}) => { _getRowValue(row: unknown): unknown };

/** A session as the connector leaves it: UTC, NTZ and LTZ pinned, TZ not. */
const SESSION = {
   JS_TREAT_INTEGER_AS_BIGINT: true,
   TIMEZONE: "UTC",
   TIMESTAMP_OUTPUT_FORMAT: "YYYY-MM-DD HH24:MI:SS.FF3 TZHTZM",
   TIMESTAMP_NTZ_OUTPUT_FORMAT: "YYYY-MM-DDTHH24:MI:SS.FF3TZH:TZM",
   TIMESTAMP_LTZ_OUTPUT_FORMAT: "YYYY-MM-DDTHH24:MI:SS.FF3TZH:TZM",
   DATE_OUTPUT_FORMAT: "YYYY-MM-DD",
};

/** The value snowflake-sdk hands back for one raw wire value of a column. */
export function driverValue(type: string, raw: string, scale = 0): unknown {
   const column = new SdkColumn({
      columnMetadata: { name: "c", type, scale, precision: 38, nullable: true },
      index: 0,
      statementParameters: SESSION,
      resultVersion: "1",
      onPrecisionLoss: () => {},
      onNonJsonCompliantVariant: () => {},
   });
   return column._getRowValue({ values: [raw], _arrayProcessedColumns: [] });
}

/**
 * A Publisher Snowflake connection whose executor answers every statement
 * from `rows` (built fresh per call, as the driver builds them), and a
 * DESCRIBE from `describe`. No pool connection is made.
 */
export function fakeSnowflake(
   rows: () => Record<string, unknown>[],
   describe: { name: string; type: string }[] = [],
): PublisherSnowflakeConnection {
   const connection = new PublisherSnowflakeConnection("snowflake", {
      connOptions: {
         account: "test-account",
         username: "test-user",
         warehouse: "test-warehouse",
         password: "pw",
         jsTreatIntegerAsBigInt: true,
      },
      poolOptions: { min: 0, max: 1 },
   });
   const batch = async (sql: string) => {
      if (/^\s*DESCRIBE/i.test(sql)) return describe;
      if (/^\s*CREATE/i.test(sql)) return [];
      return rows();
   };
   (connection as unknown as { executor: unknown }).executor = {
      batch,
      tryBatch: batch,
      stream: async () =>
         (async function* () {
            yield* rows();
         })(),
      done: async () => {},
   };
   return connection;
}

const sdkErrors = sdkRequire("./lib/errors") as {
   createOperationFailedError: (
      code: string,
      data: Record<string, unknown>,
      message: string,
      sqlState: string,
   ) => Error;
};

/**
 * The error snowflake-sdk raises when Snowflake's server rejects a statement,
 * built by the SDK's own constructor from what the server sent: its `code`
 * (a string, such as "002003"), SQLSTATE and message.
 */
export function snowflakeServerError(
   code: string,
   sqlState: string,
   message: string,
): Error {
   return sdkErrors.createOperationFailedError(
      code,
      { sqlState },
      message,
      sqlState,
   );
}

/**
 * A Publisher Snowflake connection whose every statement fails with `error`,
 * the way the real executor does: batch and stream reject, and tryBatch
 * swallows the error and resolves undefined.
 */
export function failingSnowflake(
   error: () => Error,
): PublisherSnowflakeConnection {
   const connection = fakeSnowflake(() => []);
   const fail = async () => {
      throw error();
   };
   (connection as unknown as { executor: unknown }).executor = {
      batch: fail,
      tryBatch: async () => undefined,
      stream: fail,
      done: async () => {},
   };
   return connection;
}
