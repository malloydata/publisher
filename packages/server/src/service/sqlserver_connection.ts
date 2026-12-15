// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL Server connection Publisher serves: Malloy's `SQLServerConnection`
 * with its mssql pool replaced by the session broker's
 * ({@link BrokeredSqlServerPool}), so every statement it sends, a query, a
 * table or `.sql()` schema read, a catalog read or a connection test, takes a
 * session from its database's one pool, in its scope's lane.
 */

import {
   SQLServerConnection,
   type SQLServerConfiguration,
} from "@malloydata/db-sqlserver";
import type { components } from "../api";
import {
   BrokeredSqlServerPool,
   laneSettingsBatch,
} from "./sessions/sqlserver_sessions";
import {
   currentSessionScope,
   type SessionScope,
   withSessionScope,
} from "./sessions/scope";

type ApiConnection = components["schemas"]["Connection"];

/** What the broker needs of a SQL Server connection beyond its config. */
export interface SqlServerSessionOptions {
   sessionLimit?: number;
   pooler?: "none" | "transaction";
   /** A connection test's: a group of its own, every session a fresh login, closed after use. */
   probe?: boolean;
   /** The environment that names the connection, for /status and its warnings. */
   environment?: string;
}

/** The `metadata` lane, keeping the caller's path when it already reads in that lane. */
function metadataScope(path: string): SessionScope {
   const scope = currentSessionScope();
   return {
      lane: "metadata",
      path: scope?.lane === "metadata" && scope.path ? scope.path : path,
   };
}

export class EnvironmentSQLServerConnection extends SQLServerConnection {
   private brokered?: BrokeredSqlServerPool;
   private closed = false;

   constructor(
      name: string,
      private readonly sqlserverConfig: SQLServerConfiguration,
      private readonly sessions: SqlServerSessionOptions = {},
   ) {
      super(name, sqlserverConfig);
      // MALLOY-GAP(unfiled): SQLServerConnection takes no pool or pool
      // factory, so the broker's is set on its private `pool` field.
      // The connector reads its pool from this field (`getPool()` returns it
      // when set, and builds an mssql pool of its own only when it is not).
      // A getter builds the broker's pool on first use, so a config the
      // connector refuses (a connectionString beside other fields) fails the
      // first statement, as before, not the lookup; the setter ignores the
      // connector's own drain, which would clear it.
      Object.defineProperty(this, "pool", {
         configurable: true,
         enumerable: false,
         get: () => this.brokeredPool(),
         set: () => undefined,
      });
      // The connector sends its SET options and the connection's setupSQL
      // ahead of every batch, after the lane's settings were applied at lend,
      // so a setupSQL that sets LOCK_TIMEOUT (say) would replace the lane's.
      // The lane's settings go after it again, as Postgres applies its lane
      // settings after the connection's setup.
      // MALLOY-GAP(unfiled): the batch prefix is a private method.
      const self = this as unknown as { batchPrefix: () => string };
      const prefix = self.batchPrefix.bind(this);
      if (sqlserverConfig.setupSQL) {
         self.batchPrefix = () => {
            const scope = currentSessionScope();
            return `${prefix()}${laneSettingsBatch(
               scope?.lane ?? "query",
               scope?.path ?? "query",
            )}\n`;
         };
      }
   }

   /** This connection's pool over the broker, made on first use. */
   brokeredPool(): BrokeredSqlServerPool {
      this.brokered ??= new BrokeredSqlServerPool({
         connectionName: this.name,
         config: this.sqlserverConfig,
         ...this.sessions,
      });
      // Closed before its first statement: refuse that statement too.
      if (this.closed) void this.brokered.retire();
      return this.brokered;
   }

   // A table's schema read is a catalog read: the `metadata` lane, whatever
   // lane the caller's own statements go in.
   async fetchTableSchema(
      ...args: Parameters<SQLServerConnection["fetchTableSchema"]>
   ): ReturnType<SQLServerConnection["fetchTableSchema"]> {
      return withSessionScope(metadataScope("schema"), () =>
         super.fetchTableSchema(...args),
      );
   }

   async fetchSelectSchema(
      ...args: Parameters<SQLServerConnection["fetchSelectSchema"]>
   ): ReturnType<SQLServerConnection["fetchSelectSchema"]> {
      return withSessionScope(metadataScope("sql-schema"), () =>
         super.fetchSelectSchema(...args),
      );
   }

   /**
    * A connection test is not a catalog read: the `query` lane, so catalog
    * reads, at most two at a time on a database, cannot make it wait out
    * `sessions.waitMs`. As in `EnvironmentPooledPostgresConnection.test`.
    */
   async test(): Promise<void> {
      return withSessionScope({ lane: "query", path: "test" }, () =>
         super.test(),
      );
   }

   /** Leave the broker; resolves once every statement this connection runs has given its session back. */
   async drain(): Promise<void> {
      await this.brokered?.end();
   }

   /** Leave the broker for good: a statement after it is refused, not joined again. */
   async close(): Promise<void> {
      this.closed = true;
      await this.brokered?.retire();
   }
}

/**
 * The connector's configuration from a `sqlserver` core entry, read as
 * Malloy's own `sqlserver` factory reads it: each field by its type, anything
 * else left out.
 */
export function sqlserverConfigFromEntry(
   entry: Record<string, unknown>,
): SQLServerConfiguration {
   const str = (key: string) =>
      typeof entry[key] === "string" ? (entry[key] as string) : undefined;
   const num = (key: string) =>
      typeof entry[key] === "number" ? (entry[key] as number) : undefined;
   const bool = (key: string) =>
      typeof entry[key] === "boolean" ? (entry[key] as boolean) : undefined;
   const config: SQLServerConfiguration = {
      server: str("server"),
      port: num("port"),
      instanceName: str("instanceName"),
      database: str("database"),
      authentication: str("authentication") as
         | SQLServerConfiguration["authentication"]
         | undefined,
      user: str("user"),
      password: str("password"),
      domain: str("domain"),
      clientId: str("clientId"),
      tenantId: str("tenantId"),
      clientSecret: str("clientSecret"),
      accessToken: str("accessToken"),
      encrypt: bool("encrypt"),
      trustServerCertificate: bool("trustServerCertificate"),
      hostNameInCertificate: str("hostNameInCertificate"),
      applicationName: str("applicationName"),
      readOnlyIntent: bool("readOnlyIntent"),
      multiSubnetFailover: bool("multiSubnetFailover"),
      connectionString: str("connectionString"),
      setupSQL: str("setupSQL"),
      poolMin: num("poolMin"),
      poolMax: num("poolMax"),
      requestTimeoutMs: num("requestTimeoutMs"),
   };
   // The connector refuses a connectionString beside any defined field.
   return Object.fromEntries(
      Object.entries(config).filter(([, v]) => v !== undefined),
   ) as SQLServerConfiguration;
}

/** A SQL Server connection's session fields, for the broker. */
export function sqlserverSessionOptions(
   api: ApiConnection,
   {
      probe = false,
      environment,
   }: { probe?: boolean; environment?: string } = {},
): SqlServerSessionOptions {
   return {
      ...(probe ? { probe: true } : {}),
      ...(environment !== undefined ? { environment } : {}),
      ...(api.sessionLimit !== undefined && api.sessionLimit !== null
         ? { sessionLimit: api.sessionLimit }
         : {}),
      ...(api.pooler ? { pooler: api.pooler } : {}),
   };
}

/** The served connection for a `sqlserver` core entry. */
export function buildEnvironmentSqlServerConnection(
   name: string,
   entry: Record<string, unknown>,
   api: ApiConnection,
   options: { probe?: boolean; environment?: string } = {},
): EnvironmentSQLServerConnection {
   return new EnvironmentSQLServerConnection(
      name,
      sqlserverConfigFromEntry(entry),
      sqlserverSessionOptions(api, options),
   );
}
