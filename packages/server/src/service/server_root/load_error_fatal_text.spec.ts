// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { callerVisibleEvent, Environment } from "../environment/environment";
import { packageLoadProblems } from "./environment_store";

/**
 * A load, mount or stale-reload record is read back by /status `loadErrors`,
 * MCP `get_status`, `list_packages` and `get_context` notes. A DuckDB
 * INTERNAL or FATAL error's text, which can quote a value or a server path,
 * is recorded as fixed words wherever it sits in the message: at the top, or
 * wrapped by the compile problem that carried it (#2379). Any other error
 * keeps its text.
 */
const VALUE = "alice@example.com";
const FATAL = `INTERNAL Error: Attempted to compare '${VALUE}'\nThis error signals an assertion failure within DuckDB.`;
/** A real DuckDB 1.5.5 INTERNAL error (an encrypted Parquet re-read), as its driver gives it: a stack trace and a hint follow its first line. */
const REAL_INTERNAL =
   "INTERNAL Error: Attempted to dereference shared_ptr that is NULL!\n\nStack Trace:\n\n0        duckdb::Exception::ToJSON(duckdb::ExceptionType, std::__1::basic_string<char, std::__1::char_traits<char>, std::__1::allocator<char>> const&) + 48\n1        duckdb::InternalException::InternalException(std::__1::basic_string<char, std::__1::char_traits<char>, std::__1::allocator<char>> const&) + 32\n2        duckdb::shared_ptr<duckdb::EncryptionUtil, true>::operator*() const + 92\n3        duckdb::ParquetReader::ReadEncrypted(duckdb_apache::thrift::TBase&, duckdb_apache::thrift::protocol::TProtocol&, duckdb::CryptoMetaData&) const + 72\n4        duckdb::ColumnReader::PrepareRead(duckdb::optional_ptr<duckdb::TableFilter const, true>, duckdb::optional_ptr<duckdb::TableFilterState, true>) + 312\n5        duckdb::ColumnReader::DirectFilter(unsigned long long, unsigned char*, unsigned char*, duckdb::Vector&, duckdb::TableFilter const&, duckdb::TableFilterState&, duckdb::SelectionVector&, unsigned long long&) + 204\n6        duckdb::ParquetReader::Scan(duckdb::ClientContext&, duckdb::ParquetReaderScanState&, duckdb::DataChunk&) + 1228\n7        duckdb::MultiFileFunction<duckdb::ParquetMultiFileInfo>::MultiFileScan(duckdb::ClientContext&, duckdb::TableFunctionInput&, duckdb::DataChunk&) + 220\n8        duckdb::PhysicalTableScan::GetDataInternal(duckdb::ExecutionContext&, duckdb::DataChunk&, duckdb::OperatorSourceInput&) const + 164\n9        duckdb::PipelineExecutor::FetchFromSource(duckdb::DataChunk&) + 140\n10       duckdb::PipelineExecutor::Execute(unsigned long long) + 280\n11       duckdb::PipelineTask::ExecuteTask(duckdb::TaskExecutionMode) + 260\n12       duckdb::ExecutorTask::Execute(duckdb::TaskExecutionMode) + 288\n13       duckdb::Executor::ExecuteTask(bool) + 556\n14       duckdb::ClientContext::ExecuteTaskInternal(duckdb::ClientContextLock&, duckdb::BaseQueryResult&, bool) + 60\n15       duckdb::PendingQueryResult::ExecuteInternal(duckdb::ClientContextLock&) + 104\n16       duckdb::ClientContext::Query(std::__1::basic_string<char, std::__1::char_traits<char>, std::__1::allocator<char>> const&, duckdb::QueryParameters) + 460\n17       duckdb::Connection::Query(std::__1::basic_string<char, std::__1::char_traits<char>, std::__1::allocator<char>> const&) + 44\n18       duckdb_query + 164\n19       QueryWorker::Execute() + 192\n20       Napi::AsyncWorker::OnExecute(Napi::Env) + 32\n21       bun + 21182312\n22       bun + 3941348\n23       bun + 3940232\n24       bun + 3370552\n25       _pthread_start + 136\n26       thread_start + 8\n\nThis error signals an assertion failure within DuckDB. This usually occurs due to unexpected conditions or errors in the program's logic.\nFor more information, see https://duckdb.org/docs/stable/dev/internal_errors";
const WRAPPED = `Error(s) compiling model:\nm.malloy:3:1: Invalid SQL, ${FATAL.replace(/\n/g, "\n    ")}`;
const CATALOG =
   'Error(s) compiling model:\nm.malloy:3:1: Catalog Error: Table with name "ordrs" does not exist!';

function recorded(event: ReturnType<typeof callerVisibleEvent>): string {
   if (event.type === "reloadFailed") return event.stale.message;
   if (event.type === "recordLoadError" || event.type === "recordMountError")
      return event.message;
   throw new Error(`unexpected ${event.type}`);
}

const EVENTS = (message: string) =>
   [
      { type: "recordLoadError", message },
      { type: "recordMountError", message },
      {
         type: "reloadFailed",
         stale: { message, failedAt: "2026-12-16T00:00:00Z" },
      },
   ] as Parameters<typeof callerVisibleEvent>[0][];

describe("a DuckDB fatal error in a package's load record", () => {
   it("is fixed words on a load, mount and stale-reload record", () => {
      for (const event of EVENTS(FATAL)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).not.toContain("assertion failure");
         expect(message).toStartWith("INTERNAL Error: ");
         expect(message).toContain("text is withheld");
      }
   });

   it("is fixed words when a compile problem wraps it, keeping what precedes it", () => {
      for (const event of EVENTS(WRAPPED)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).toStartWith(
            "Error(s) compiling model:\nm.malloy:3:1: Invalid SQL, INTERNAL Error: ",
         );
      }
   });

   it("withholds only the fatal problem's text, keeping every problem listed after it", () => {
      // As a load of a model with three problems throws it: Malloy indents
      // DuckDB's continuation lines under `Invalid SQL, `.
      const three = [
         "Error(s) compiling model:",
         "FILE: m.malloy",
         `line 1: Invalid SQL, INTERNAL Error: Attempted to compare '${VALUE}'`,
         "    This error signals an assertion failure within DuckDB.",
         '  | source: a is duckdb.sql("select 1 as fatal_marker")',
         "  |              ^",
         'line 2: Invalid SQL, Catalog Error: Table with name "ordrs" does not exist!',
         '  | source: b is duckdb.sql("select 1 as catalog_marker")',
         "  |              ^",
         "line 3: 'revnue' is not defined",
      ].join("\n");
      for (const event of EVENTS(three)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain(VALUE);
         expect(message).not.toContain("assertion failure");
         expect(message).toContain(
            "line 1: Invalid SQL, INTERNAL Error: this statement crashed",
         );
         // The model's echoed line goes with the withheld problem.
         expect(message).not.toContain("fatal_marker");
         expect(message).toContain(
            'line 2: Invalid SQL, Catalog Error: Table with name "ordrs" does not exist!',
         );
         expect(message).toEndWith("line 3: 'revnue' is not defined");
      }
   });

   it("withholds a real INTERNAL error's stack trace however it is wrapped", () => {
      // As a table() schema read's error reaches a load record: Malloy logs
      // the driver's text as it is, so its stack trace is not indented.
      const table = [
         "Error(s) compiling model:",
         "FILE: m.malloy",
         `line 1: ${REAL_INTERNAL}`,
         "  | source: a is duckdb.table('x.parquet')",
         "line 2: 'revnue' is not defined",
         "FILE: other.malloy",
         "line 4: 'cost' is not defined",
      ].join("\n");
      for (const event of EVENTS(table)) {
         const message = recorded(callerVisibleEvent(event));
         expect(message).not.toContain("Stack Trace");
         expect(message).not.toContain("duckdb::");
         expect(message).not.toContain("shared_ptr");
         expect(message).toContain("line 1: INTERNAL Error: this statement");
         expect(message).toEndWith(
            "line 2: 'revnue' is not defined\nFILE: other.malloy\nline 4: 'cost' is not defined",
         );
      }
      // Wrapped by anything but Malloy's problem list: cut to the end.
      for (const event of EVENTS(`duckdb could not read x: ${REAL_INTERNAL}`))
         expect(recorded(callerVisibleEvent(event))).toBe(
            "duckdb could not read x: INTERNAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.",
         );
   });

   it("withholds it in an extract finding's message and detail", () => {
      const event = callerVisibleEvent({
         type: "recordLoadError",
         message: "m",
         extractFindings: [
            {
               code: "extract-origin-incompatible",
               modelPath: "m.malloy",
               message: `duckdb could not describe orders_extract: ${FATAL}`,
               detail: `connection: duckdb; query: SELECT * FROM t; error: ${REAL_INTERNAL}`,
            },
         ],
      });
      const json = JSON.stringify(event);
      expect(json).not.toContain(VALUE);
      expect(json).not.toContain("assertion failure");
      expect(json).not.toContain("Stack Trace");
      expect(json).toContain(
         "connection: duckdb; query: SELECT * FROM t; error: INTERNAL Error: ",
      );
      expect(json).toContain(
         "duckdb could not describe orders_extract: INTERNAL Error: ",
      );
   });

   it("keeps any other error's text, and DuckDB's invalidation answer", () => {
      const invalidated =
         "FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.";
      // A word that only ends in the class name is not DuckDB's text.
      const named =
         'Binder Error: column "NONFATAL Error:" or "x_INTERNAL Error:" or "1FATAL Error:" not found';
      for (const text of [CATALOG, invalidated, named])
         for (const event of EVENTS(text))
            expect(recorded(callerVisibleEvent(event))).toBe(text);
   });

   describe("as /status reads it back", () => {
      let rootDir: string;
      beforeEach(async () => {
         rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-fatal-"));
      });
      afterEach(async () => {
         await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
      });

      it("lists the package with fixed words in its loadErrors entry", async () => {
         const envPath = path.join(rootDir, "env");
         await fs.mkdir(envPath, { recursive: true });
         const env = await Environment.create("e", envPath, []);
         env.setPackageMountError("p", WRAPPED);
         const [entry] = packageLoadProblems("e", env);
         expect(entry.package).toBe("p");
         expect(entry.message).not.toContain(VALUE);
         expect(entry.message).toContain("Invalid SQL, INTERNAL Error: ");
      });
   });
});
