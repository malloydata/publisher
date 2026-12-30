---
section: clients
breaking: yes
situation: A client, dashboard or log query that reads `code`, `declineCode` or the reason `NOT_SERVED` of a skipped table: in a query's `path.considered`, in MCP's `path.firstSkip`, in an access record, or as `publisher_query_route_total{reason}`
before: a skipped table has a `reason`, often `NOT_SERVED`, and `code` and `declineCode` say more
after: `reason` and `detail` alone say why. `code`, `declineCode` and `NOT_SERVED` are gone, and seven reasons are new
action: read `reason`, by [the table below](#why-a-stored-table-was-skipped-old-and-new), and generate the client again. To count the tables that never serve, read `path.warnings`, whose `code` keeps its words. Reports and access records saved before the upgrade keep the old form
check: Search clients, dashboards and log queries for `declineCode` and `NOT_SERVED`, and for `code` read from a skipped table.
---

### Why a stored table was skipped: old and new

| `NOT_SERVED` with                                                                   | New `reason`                              |
| ----------------------------------------------------------------------------------- | ----------------------------------------- |
| `code` `refused`                                                                    | `REFUSED`                                 |
| `code` `unreachable`                                                                | `UNREACHABLE`                             |
| `code` `connection_cannot_hold_table`                                               | `CONNECTION_CANNOT_HOLD_TABLE`            |
| `code` `materialization_off`                                                        | `MATERIALIZATION_OFF`                     |
| `code` `incompatible`                                                               | `INCOMPATIBLE`                            |
| `code` `contract_missing`                                                           | `CONTRACT_MISSING`                        |
| `code` `row_level_gate`                                                             | `ROW_LEVEL_GATE`                          |
| `code` `served_copy`, and `declineCode` `served_copy_not_served` or none            | `SERVED_COPY`                             |
| `declineCode` `served_copy_filter_comparison`                                       | `COMPARISON_SEMANTICS`                    |
| `declineCode` `served_copy_result_order_comparison`                                 | `COMPARISON_SEMANTICS`                    |
| `declineCode` `served_copy_row_scope_comparison` or `served_copy_row_scope_inexact` | `ROW_LEVEL_GATE`                          |
| `declineCode` `served_copy_as_of_build_access`                                      | `ROW_LEVEL_GATE`                          |
| `declineCode` `rollup_not_served` or `view_not_served`                              | `READ_FAILED`: the next query tries again |

Every other reason is as before, without its `declineCode`. Where a table answers no query, `detail` now
has a sentence that says why.

A rollup that the served copy declines over the source's own filter or an access rule (the
`served_copy_row_scope_*` and `served_copy_as_of_build_access` rows) no longer has its `grain`, as with
every `ROW_LEVEL_GATE`.

`publisher_query_route_total` counts what the router itself declined, so its `reason` can be
`SERVED_COPY` and never one of the other six new words.
