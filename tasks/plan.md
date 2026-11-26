# Implementation Plan: MCP server write parity

Spec: `SPEC.md` (F = finding, D = decision, SC = success criterion). Tasks: `tasks/todo.md`.

Replaces the plan of the REST API writes (last version: commit `28dcfbbc`).

## Overview

First the refactoring of the write functions (R1), which REST and webapp profit from alone.
Then a harness that pins the three existing MCP tools, before `mcp_server/` is touched. Then
the behaviour-preserving moves (R2–R4), and the features in the order error contract, reads,
key and Mongo user, writes. Every write tool is verified through the REST API (differential
e2e).

## Architecture Decisions

Decided in the spec: D1–D17. Added by this plan:

- P1. **R1 is one commit per write function**, in the order of the design doc
  (`design_docs/WRITE_INPUT_TYPES_DESIGN.md`), each with its webapp, REST and seed callers.
  The suite is green after each.
- P2. **Two test levels for MCP**, both through the protocol, never by calling the tool
  function:
  - unit: in-process client (`create_connected_server_and_client_session`), `shared.db` patched,
    in `mcp_server/tests/`, part of CI.
  - e2e: `mcp` client over streamable-http against the `mcp-server` service of the e2e stack,
    in `e2e/mcp/`, files named `test_e2e_mcp_*.py`, no `__init__.py` (as `e2e/rest_api/`).
- P3. **The e2e `mcp-server` has no hot reload** (the server has none): after a change of
  `mcp_server/` or `shared/` the container is restarted. The sources are mounted, so no rebuild.
- P4. **T3 is two commits**: key check, then Mongo user. ❗ Deviation from the spec's "one
  commit per slice"; its rule that env variables, compose and init script go together holds
  within the second commit.
- P5. **`get_users` comes with the key check** (T3), not with the other reads (T2): it is keyed.
- P6. **The parity table test starts with T4's first write tool** as a list of expected
  failures that shrinks, so it cannot be forgotten.
- P7. **Names**, to be confirmed at the task that introduces them:
  `shared/queries.py` (composed reads), `MONGO_USER_MCP` / `MONGO_PASSWORD_MCP`,
  `MCP_ENABLE_DESTRUCTIVE_TOOLS`.
- P8 (you, 2026-11-20). **Own key variable `MCP_API_KEY`**, not `REST_API_KEY`: MCP and REST
  writes are enabled and revoked separately.
- P9 (you, 2026-11-20). **One stacked branch per phase**, each a PR:

| Branch | Phase | Tasks | Base |
|---|---|---|---|
| `upgrade_mcp_server` | spec and plan | – | as it is |
| `upgrade_mcp_server_I` | 1: R1 | 1–6 | `upgrade_mcp_server` |
| `upgrade_mcp_server_II` | 2: harness | 7–9 | `_I` |
| `upgrade_mcp_server_III` | 3: R2–R4 | 10–12 | `_II` |
| `upgrade_mcp_server_IV` | 4: error contract, reads | 13–15 | `_III` |
| `upgrade_mcp_server_V` | 5: key, Mongo user | 16–18 | `_IV` |
| `upgrade_mcp_server_VI` | 6: writes | 19–22 | `_V` |

## Dependency Graph

```
1 InputModel + suppression ─> 2 users ─> 3 projects ─> 4 settings ─> 5 assign ─> 6 parse removed
                                                                                      │
7 /health ─> 8 protocol tests ─> 9 e2e mcp-server + pins                              │
                                    │                                                 │
                                    └─> 10 reads to shared ─> 11 responses to shared ─┤
                                                                   │                  │
                                                                   └─> 12 package ────┤
                                                                          │           │
                                                    13 error wrapper <────┘           │
                                                          │                           │
                                         14 projects/settings reads                   │
                                         15 status, get_raw_files                     │
                                                          │                           │
                                         16 spikes ─> 17 key check + get_users        │
                                                          └─> 18 Mongo user, docs     │
                                                                   │                  │
                                                                   └─> 19 project writes <┘
                                                                         ─> 20 settings writes
                                                                         ─> 21 assignment writes
                                                                         ─> 22 parity, docs, SC
```

Tasks 1–6 and 7–9 are independent of each other and can run in parallel sessions.

## Commands

```bash
PY=/Users/mschwoerer/miniconda3/envs/alphakraken/bin/python
$PY -m pytest shared webapp airflow_src rest_api mcp_server   # CI set, AIRFLOW_HOME migrated
$PY -m pytest mcp_server
pre-commit run --files <changed files>                        # needs PyPI for ty
e2e/restart.sh                                                # outside the sandbox
$PY -m pytest e2e                                             # outside the sandbox
```

## Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| The request header is not readable inside a tool in stateless mode | High: D5 cannot hold | Task 16 is a spike before any key code; stop and ask |
| No client can send a custom header | High: key unusable from Claude Desktop | Task 16, second spike; decides Q2 |
| R1 changes webapp behaviour unnoticed (`users.update` messenger id, `assign` lists) | Med | The catches of the design doc are acceptance criteria of tasks 2 and 5; page tests |
| `InputModel.__init__` override and `frozen=True`, or FastAPI's `model_validate` path | Done | Task 1: `frozen` works; `model_validate` calls the override, cf. spec D18 |
| R4 changes the published image (`python /app/server.py` → `-m`), stdio clients | Med | Task 12 runs the image in stdio mode by hand; docs build command checked |
| D8 breaks clients parsing `[{"error": ...}]` | Low | Upgrade guide in task 13 |
| `destructiveHint` not available in mcp 1.13.0 | Low | Checked in task 19; if not: stop and ask (version bump is "ask first") |
| `ClosedResourceError` per request in stateless mode (F8) | Low | Looked for in the e2e logs in task 9 |
| e2e needs Docker, i.e. the user | Med: slow loop | Unit protocol tests carry most cases; e2e at the checkpoints |
| `e2e/` is untracked: harness changes are in no commit | Low | As for REST (P1 there); stated at each checkpoint |

## Open Questions

1. **Q2 of the spec** (header name): decided after task 16.
