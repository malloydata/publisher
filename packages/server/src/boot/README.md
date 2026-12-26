<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# boot

## Purpose

The composition root: the process entry point, the listeners, the command line, the boot checks,
and the wiring of every service. Nothing else constructs a long-lived service; everything below
`boot/` receives what it needs at construction. See
[`docs/configuration.md`](../../../../docs/configuration.md) for the startup signals and modes.

## Interface

**Public files:** `server.ts`.

- [`server.ts`](./server.ts): the build entry (`dist/server.mjs`). It checks the Node version
  first, applies the command line, then runs check mode, a load-and-exit mode, the admin role, or
  the main server.

Other files are reached from outside only on the allowlisted edges in `module_public.mjs`.

## Domain model

None of its own: `boot/` decides which mode the process runs in (`role`, `check`, the
load-and-exit modes) and which listeners it opens, from settings.

## Architecture

| File | Holds |
| --- | --- |
| [`server.ts`](./server.ts) | Entry: Node check, argv, mode dispatch |
| [`node_version_check.ts`](./node_version_check.ts) | `PUBLISHER_UNSUPPORTED_NODE` before anything loads |
| [`cli_args.ts`](./cli_args.ts) | `--help`, generated from the settings registry |
| [`server_apis.ts`](./server_apis.ts) | Refuses settings that contradict which APIs are enabled |
| [`main_server.ts`](./main_server.ts) | Builds the store, controllers and use cases; starts the main, MCP and admin listeners |
| [`admin_server.ts`](./admin_server.ts) | The `role: admin` process: the admin listener only |
| [`listen.ts`](./listen.ts) | Listener timeouts for long requests |
| [`check.ts`](./check.ts), [`check_signals.ts`](./check_signals.ts) | Check mode (`--check`) and its exit lines |
| [`load_and_exit.ts`](./load_and_exit.ts) | The one-shot "load, report, exit" modes |
| [`mcp_config.ts`](./mcp_config.ts) | Writes the `.mcp.json` an agent finds |
| [`package_load_worker.ts`](./package_load_worker.ts) | A package-load worker's entry (`dist/package_load_worker.mjs`): it hands the worker the job that makes saves |
| [`instrumentation.ts`](./instrumentation.ts), [`heap_check.ts`](./heap_check.ts), [`event_loop_lag.ts`](./event_loop_lag.ts), [`runtime_metrics.ts`](./runtime_metrics.ts) | OpenTelemetry setup, heap and event-loop lag gauges, and which of OpenTelemetry's runtime metrics Bun gets |

Every layer is below it. R16 (`eslint.config.mjs`) lists its entry points among the adapters that
reach the environment through its ports.

## Where to start reading

1. [`server.ts`](./server.ts)
2. [`main_server.ts`](./main_server.ts)
3. [`check.ts`](./check.ts)
