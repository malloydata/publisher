// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { BEARER_TOKENS_PATTERN } from "../../constants";
import { setting } from "../setting";
import { boolean, integer, oneOf, string } from "../types";

/** The configuration design's `allow`, `authorize`, `logging`, `shutdown` table, and `tracing`. */
export const access = [
   setting({
      key: "allow.proxyConnections",
      type: boolean(),
      default: false,
      description:
         "Allow publisher connections, which make this server call a configured connectionUri.",
      notes: "Set to `true` to allow `publisher`-type proxy connections (Publisher-to-Publisher). See [connections.md](connections.md).",
      aliases: {
         env: ["PUBLISHER_ALLOW_PROXY_CONNECTIONS"],
         today: { reads: "exactly-true" },
      },
   }),
   setting({
      key: "allow.duckdbSetupSql",
      type: boolean(),
      default: false,
      description: "Allow setupSQL on environment-authored DuckDB connections.",
      notes: "Set to `true` to let environment-level `duckdb` connections carry `setupSQL`. Unset, a connection with `setupSQL` is refused at config load, on create and update, and by the connection test. `setupSQL` runs arbitrary DuckDB statements on the server, including writing host files and loading extensions, so enable it only where the people who author connections are trusted with the host. Refused under `PUBLISHER_DUCKDB_EXTENSION_FETCH_POLICY=local-only` either way. Same boolean spellings as `PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY`; any other value fails config load.",
      aliases: { env: ["PUBLISHER_ALLOW_DUCKDB_SETUP_SQL"] },
   }),
   setting({
      key: "allow.unverifiedSshHostKey",
      type: boolean(),
      default: false,
      description: "Accept a bastion host key no connection pins.",
      notes: "Set to `true` to let an SSH-proxy connection whose `ssh.hostKey` is not pinned connect anyway, logging a warning each time. Unset, such a tunnel is refused, because an unverified host key means a MITM on the publisher-to-bastion hop cannot be detected. Accepts the same spellings as every other boolean here -- `true`, `1`, `yes`, `on`, case-insensitive and trimmed. Any other value fails config load rather than opting in silently. See [connections.md](connections.md).",
      aliases: { env: ["PUBLISHER_ALLOW_UNVERIFIED_SSH_HOST_KEY"] },
   }),
   setting({
      key: "allow.s3CredentialChain",
      type: oneOf(["any", "destinations-only", "off"]),
      // The one permission on by default: deployments that read S3 through
      // the host's own role depend on it.
      default: "any",
      description:
         "Where an s3 connection may use the host's credentials: any, destinations-only or off.",
      notes: "Where an S3 connection or attachment may use `provider: credential_chain`, which makes DuckDB resolve the **host's own** credentials (an EKS pod's IRSA role, an EC2 instance profile) instead of a configured key pair. `any`: allowed everywhere. `destinations-only`: allowed on a [storage destination](connections.md#storage-destinations) and on an admin-API catalog, and refused on an environment connection or attachment, which an author may supply. A destination is declared by whoever writes the environment (its config file, or `storageDestinations` on `POST`/`PATCH /environments`), so under this policy keep those writes to operators. `off`: refused everywhere. A refused config fails at load, on create and update, and by the connection test, with an error naming the policy. Any other value fails startup.",
      aliases: { env: ["S3_CREDENTIAL_CHAIN_POLICY"] },
   }),
   setting({
      key: "allow.azureCredentialChain",
      type: oneOf(["any", "destinations-only", "off"]),
      // As allow.s3CredentialChain: a cell that reads Azure storage through
      // the pod's workload identity depends on it.
      default: "any",
      description:
         "Where an Azure DuckLake storage connection may use the host's identity: any, destinations-only or off.",
      notes: "Where a DuckLake catalog's Azure storage (`storage.azureConnection`) may use `provider: credential_chain`, which makes DuckDB sign as the **host's own** Azure identity (an AKS pod's workload identity, a managed identity, an `AZURE_*` service principal in the environment) instead of a configured service principal. The same three values as `allow.s3CredentialChain`: `any`, allowed everywhere; `destinations-only`, allowed on a [storage destination](connections.md#storage-destinations) and on an admin-API catalog, and refused on an environment connection, which an author may supply; `off`, refused everywhere. A refused config fails at load, on create and update, and by the connection test, with an error naming the policy. Any other value fails startup.",
   }),
   setting({
      key: "auth.bearerTokens",
      type: string({
         pattern: BEARER_TOKENS_PATTERN,
         expected:
            "one or more bearer tokens, each at least 16 characters of letters, digits and - . _ ~ + / (optionally ending in =), separated by commas",
      }),
      secret: true,
      blankWarning:
         "token authentication is OFF, and every listener answers without a token. Give it a value, or remove it.",
      description:
         "Bearer tokens every request to the REST, MCP and admin listeners must carry; unset, no token is asked for.",
      notes: "Opt-in authentication on every listener. Set, each request to the REST API (the Console, data apps and `/metrics` included), the MCP endpoint and the admin API must carry the token, as `Authorization: Bearer <token>` or as `X-Publisher-Auth: <token>` (for a gateway that already puts the end user's own credential in `Authorization`; either header with a valid token passes), compared in constant time, or it is answered `401` with `reason: UNAUTHENTICATED` and a `WWW-Authenticate: Bearer` header. Exempt: `GET /health`, `/health/liveness`, `/health/readiness` on each listener, CORS preflights on the REST and MCP ports, and `/metrics` when `auth.metricsOpen` is on. `GET /api/v0/status` on the REST port answers a request that sends neither header with only `operationalState` and `redacted: true`, and one that sends either header the whole body if a token matches, `401` if not. `GET /health/readiness?strict=true` names what failed to load only to a request with a valid token. The normal state is one token, set on every caller before it is set here; a second, separated by a comma, is only for while one rotates: add the new one, move callers to it, then remove the old. Each token is at least 16 characters of letters, digits and `-._~+/`, optionally ending in `=`; anything else fails startup. Unset, the default, nothing changes. It authenticates the caller in front of Publisher (a gateway, a control plane, an agent's MCP client), not end users. A browser cannot add the header itself, so the Console and data apps work only through a proxy or gateway that adds it. A secret, so it has no flag, and in the file it must be a whole `${VAR}` reference. See [security-posture.md](security-posture.md#bearer-token-authentication).",
   }),
   setting({
      key: "auth.metricsOpen",
      type: boolean(),
      default: false,
      description:
         "Leave /metrics open to requests without a token while auth.bearerTokens is set.",
      notes: "With `auth.bearerTokens` set, `/metrics` (on the REST port, and on the admin port where it serves one) needs a token like every other route. Set this to `true` to leave it open, for a scraper that cannot send a header; the metrics carry counts, timings and memory sizes, and route and environment names as labels. Ignored while `auth.bearerTokens` is unset.",
   }),
   setting({
      key: "authorize.bypassSecret",
      type: string(),
      secret: true,
      description:
         "Secret a request presents in x-publisher-bypass-authorize to skip #(authorize) gates.",
      notes: "A secret that, sent in the `x-publisher-bypass-authorize` header, skips `#(authorize)` gates for that request. Unset, the header does nothing. See [authorize-bypass-deployment.md](authorize-bypass-deployment.md).",
      aliases: { env: ["PUBLISHER_BYPASS_AUTHORIZE_SECRET"] },
   }),
   setting({
      key: "authorize.bypassSecretPrevious",
      type: string(),
      secret: true,
      description:
         "A second secret the bypass header is also accepted with, while the bypass secret rotates.",
      notes: "Accepted in the `x-publisher-bypass-authorize` header as well as `authorize.bypassSecret`, so the secret can rotate without a window where callers and servers disagree. Set it to the old secret, set `authorize.bypassSecret` to the new one, move callers to the new one, then unset it. Ignored while `authorize.bypassSecret` is unset. Each request it admits counts in `publisher_authorize_bypass_previous_secret_total`. See [authorize-bypass-deployment.md](authorize-bypass-deployment.md#rotating-the-secret).",
   }),
   setting({
      key: "logging.level",
      type: oneOf(["error", "warn", "info", "verbose", "debug", "silly"]),
      default: "debug",
      description: "Least severe level logged.",
      notes: "One of `error`, `warn`, `info`, `verbose`, `debug`, `silly`.",
      aliases: { env: ["LOG_LEVEL"] },
   }),
   setting({
      key: "logging.responseBodiesEnabled",
      type: boolean(),
      default: true,
      description: "Log response bodies.",
      notes: "Whether response bodies are logged. The deprecated `DISABLE_RESPONSE_LOGGING` says the opposite: `DISABLE_RESPONSE_LOGGING=true` (or `1`) is `false` here.",
      aliases: {
         env: ["DISABLE_RESPONSE_LOGGING"],
         negated: true,
         today: { reads: "true-or-1" },
      },
   }),
   setting({
      key: "tracing.sqlStatementsEnabled",
      type: boolean(),
      default: false,
      description:
         "Keep the SQL statement text on database client trace spans.",
      notes: "Whether the spans OpenTelemetry's database client instrumentations make (`pg`, `mysql2`, `tedious` and the others in the auto set) keep the statement they ran, as `db.query.text` (or `db.statement`). Off by default: spans carry no SQL statement text unless this is on. Off, a database span's error text is reduced to the error's code, since a driver's message can quote the statement's values, and its name to the SQL operation. On, the statement and the driver's error text are kept, masked as a log line's are. Either way, spans carry no query parameter values. Only matters with `OTEL_EXPORTER_OTLP_ENDPOINT` set. See [Core operation metrics, logs and traces](configuration.md#core-operation-metrics-logs-and-traces).",
   }),
   setting({
      key: "shutdown.drainDurationSeconds",
      type: integer({ min: 0 }),
      default: 0,
      description:
         "Seconds to report draining before closing the listeners on shutdown.",
      notes: "After SIGTERM (or Ctrl+C: SIGINT, and SIGBREAK on Windows), how long to keep serving in-flight and new requests (readiness reports not-ready immediately) before the server starts refusing new traffic.",
      aliases: {
         env: ["SHUTDOWN_DRAIN_DURATION_SECONDS"],
         flags: ["--shutdown_drain_duration_seconds"],
      },
   }),
   setting({
      key: "shutdown.runDrainSeconds",
      type: integer({ min: 0 }),
      default: 0,
      description:
         "Seconds a shutdown waits for materialization runs to finish before interrupting them.",
      notes: "On SIGTERM or Ctrl+C (or any graceful shutdown), how long to wait for the materialization runs in flight in this process to finish on their own before interrupting them (see {shutdown.runCancelSeconds}). The wait starts as the shutdown begins and ends early once no run is left. `0`, the default, interrupts them at once. A run that finishes in time commits as usual. Size `terminationGracePeriodSeconds` (Kubernetes) or `--stop-timeout` (Docker) above the longer of {shutdown.drainDurationSeconds} and this plus {shutdown.runCancelSeconds}, plus {shutdown.gracefulCloseTimeoutSeconds}: the runs' waits begin with the shutdown and run beside the listeners' drain, and the graceful-close wait follows both, or the process is killed first. See [local-state.md](local-state.md#a-run-and-a-shutdown).",
   }),
   setting({
      key: "shutdown.runCancelSeconds",
      type: integer({ min: 0 }),
      default: 10,
      description:
         "Seconds a shutdown waits for interrupted materialization runs to unwind before closing the store.",
      notes: "On SIGTERM or Ctrl+C (or any graceful shutdown), once {shutdown.runDrainSeconds} has passed, every materialization run still in flight in this process is aborted as a stop is, so its warehouse statement is cancelled where the driver can (a BigQuery job's cancel, a Postgres cancel, a DuckDB interrupt), and the shutdown waits up to this long for the runs to unwind before it closes Publisher's store. Each run that unwinds records `FAILED` with `Interrupted: the server shut down`, `metadata.errorCode` `RUN_INTERRUPTED` and `metadata.errorRetryable` `true`. A run still unwinding when the wait ends (a statement that ignores its cancel) is left active, and the next boot fails it the same way. `0` aborts the runs and does not wait. See [local-state.md](local-state.md#a-run-and-a-shutdown).",
   }),
   setting({
      key: "shutdown.gracefulCloseTimeoutSeconds",
      type: integer({ min: 0 }),
      default: 0,
      description:
         "Seconds to wait after closing the listeners before exiting.",
      notes: "Time to wait for in-flight requests to drain before forcing close.",
      aliases: {
         env: ["SHUTDOWN_GRACEFUL_CLOSE_TIMEOUT_SECONDS"],
         flags: ["--shutdown_graceful_close_timeout_seconds"],
      },
   }),
];
