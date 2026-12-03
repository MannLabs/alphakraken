# Tasks: MCP server write parity

Plan: `tasks/plan.md`. Spec: `SPEC.md`. Commands and `$PY` as in the plan.

Every task's verification includes, besides its own checks:
- `$PY -m pytest shared webapp airflow_src rest_api mcp_server` green
- `pre-commit run --files <changed files>` clean
- one commit, new, never amended

Branches: one per phase, cf. plan P9.

e2e (`e2e/restart.sh`, `$PY -m pytest e2e`) needs Docker and is run by the user. A task that
needs a restart or a rebuild of the stack says so.

MCP tests go through the protocol (plan P2), never by calling the tool function.

## Phase 1: R1, write functions take the input type

- [x] **1: `InputModel` raises `InvalidInputError`; `alerts.add_suppression(new)`** (`b46aac96`)
  - Acceptance:
    - `InputModel.__init__` turns a `pydantic.ValidationError` into `InvalidInputError` with the
      messages of today's `parse`; a test shows it with `frozen=True`.
    - A REST body that fails still gives 422 with `<field>: <message>`, together with the errors
      of the other parameters (spec D20, which superseded D18 on 2026-12-02).
    - `add_suppression(new: NewSuppression)`; `webapp/pages_/admin.py` builds the type inside
      its `toast_result`.
  - Verify: `$PY -m pytest shared/tests/domain shared/tests/db/test_alerts.py webapp rest_api`
  - Depends on: none
  - Files: `shared/domain/inputs.py`, `shared/db/alerts.py`, `webapp/pages_/admin.py`, their tests
  - Size: M

- [x] **2: `users.add(new)`, `users.update(email, changes)`** (`2917215a`)
  - Acceptance:
    - `UserUpdate.messenger_id` is required; `NewUser.messenger_id` has a default.
    - A test: an update that leaves out the messenger id is rejected, never clears the stored one.
    - The bulk add builds one `NewUser` per row inside its `try`; its messages are unchanged.
  - Verify: `$PY -m pytest shared/tests/db/test_users.py shared/tests/domain/test_users.py webapp`
  - Depends on: 1
  - Files: `shared/db/users.py`, `shared/domain/users.py`, `webapp/pages_/admin.py`, their tests
  - Size: M

- [x] **3: `projects.add(new, *, allow_fallback)`** (`5394811b`)
  - Acceptance:
    - Callers build `NewProject`: webapp page, `POST /projects/` (passes its body), both seeds.
    - `rest_api` and its integration tests unchanged in what they assert.
  - Verify: `$PY -m pytest shared/tests/db/test_projects_and_settings.py webapp rest_api`
  - Depends on: 1
  - Files: `shared/db/projects.py`, `webapp/pages_/projects.py`, `rest_api/routers/projects.py`,
    `rest_api/tests/integration/seed.py`, `e2e/seed.py`, tests
  - Size: M

- [x] **4: `settings.create(new, *, archive_previous=False)`** (`c885ab04`)
  - Acceptance:
    - Callers build `NewSettings`: webapp page, `POST /settings/`, both seeds.
    - The resource defaults are still filled when the caller leaves them out.
  - Verify: as 3, plus `shared/tests/domain/test_settings.py`
  - Depends on: 1
  - Files: `shared/db/settings.py`, `webapp/pages_/settings.py`, `rest_api/routers/settings.py`,
    both seeds, tests
  - Size: M

- [x] **5: `project_settings.assign(new, *, allow_fallback)`** (`a8fadc40`)
  - Acceptance:
    - `NewAssignment` keeps its four lists without defaults (spec R1, deviation); every caller
      passes all four.
    - `scopes` left out is still an error, not "all instruments".
  - Verify: as 3
  - Depends on: 1
  - Files: `shared/db/project_settings.py`, `webapp/pages_/projects.py`,
    `rest_api/routers/assignments.py`, both seeds, tests
  - Size: M

- [x] **6: `parse` removed** (`abf24aa3`)
  - Acceptance:
    - `raw_files.update` and `status.update` build their input types themselves (`status.update`
      is not named in the design doc, but uses `parse` too).
    - `parse` and `shared/tests/db/test_write_signatures.py` are gone (the latter with task 5,
      when its last row became void).
    - Caller note in `shared/db/__init__.py`: rule 1 gone, rule 2 states F1 as verified.
  - Verify: `grep -rn "parse(" shared webapp rest_api --include='*.py'` shows no `inputs.parse`
  - Depends on: 2, 3, 4, 5
  - Files: `shared/domain/inputs.py`, `shared/db/raw_files.py`, `shared/db/status.py`,
    `shared/db/__init__.py`, tests
  - Size: S

### Checkpoint A: R1

- [x] CI set green (2026-11-26: 1527 passed, 75 skipped; `monitoring` 202 passed);
      e2e REST suite green on a fresh stack (2026-12-02: seed exited 0, 74 passed)
- [x] `rest_api` integration tests green (2026-12-02: 72 passed against a fresh MongoDB)
- [x] Webapp by hand: add a user, a project, settings, an assignment, a suppression; an invalid
      input shows its toast (you, 2026-12-02)
- [x] Review with human (2026-12-02)

## Phase 2: T0, harness before touching `mcp_server/`

- [x] **7: `/health` route** (`4e4af58a`)
  - Acceptance: `GET /health` on the streamable-http app gives 200; `/mcp` unchanged.
  - Verify: a unit test on `mcp.streamable_http_app()`
  - Depends on: none
  - Files: `mcp_server/server.py`, `mcp_server/tests/test_server.py`
  - Size: XS

- [x] **8: protocol tests of the three existing tools** (`cd1dd047`)
  - Acceptance:
    - A fixture gives an in-process client session; `shared.db` patched.
    - Per tool: the listed input schema, one happy path, the present error result
      (`[{"error": ...}]`, pinned until task 13).
    - A test documents F1: an unknown argument on a flat tool is ignored.
  - Verify: `$PY -m pytest mcp_server`
  - Depends on: none
  - Files: `mcp_server/tests/conftest.py`, `mcp_server/tests/protocol_client.py`,
    `mcp_server/tests/test_protocol.py`
  - Size: S

- [x] **9: `mcp-server` in the e2e stack, the three tools pinned** (untracked, in no commit)
  - Acceptance:
    - Service `mcp-server` in `e2e/compose.yaml`: streamable-http, own host port, sources
      mounted, healthy through `/health` (SC5).
    - `e2e/mcp/conftest.py`: a client session over HTTP; exits with a hint if the stack is down.
    - `test_e2e_mcp_reads.py`: each of the three tools against the synthetic seed, results
      compared with `GET /raw_files/` for the same files (names, status, instrument).
    - The `mcp-server` log of a run is checked for `ClosedResourceError` (F8); result noted in
      `e2e/README.md`.
  - Verify: restart of the stack needed; `$PY -m pytest e2e` (user)
  - Depends on: 7
  - Files: `e2e/compose.yaml`, `e2e/e2e.env`, `e2e/README.md`, `e2e/mcp/conftest.py`,
    `e2e/mcp/test_e2e_mcp_reads.py`
  - Size: M

- [x] **9b: mcp 2.3.0** (added 2026-12-02, spec D19)
  - Acceptance:
    - `mcp==2.3.0`; `MCPServer` instead of `FastMCP`; host, port and stateless mode passed to `run`.
    - Protocol tests and e2e fixture use the public `Client`.
    - e2e: no `ClosedResourceError` traceback per request any more (0 of 18).
  - Verify: `pytest mcp_server` and `pytest e2e/mcp` in an environment with mcp 2.3.0
  - Size: S

### Checkpoint B: harness

- [x] Fresh stack: all services healthy, e2e REST and MCP green (2026-12-02: 80 passed)
- [x] Review with human (2026-12-02)

## Phase 3: R2–R4, moves without behaviour change

- [x] **10: composed reads move to `shared/queries.py`** (R2, `a255526b`)
  - Acceptance:
    - `rest_api/service.py` is gone; `get_raw_files_with_metrics` takes `limit` and `offset`.
    - `shared/queries.py` imports neither `fastapi` nor `rest_api`.
    - The service tests move along, asserting the same.
  - Verify: `$PY -m pytest shared rest_api`; `/openapi.json` unchanged (diff before/after)
  - Depends on: 6
  - Files: `shared/queries.py`, `rest_api/service.py` (moved with `git mv`), routers, tests
  - Size: M

- [x] **11: response models move to `shared/api_responses.py`** (R3, `f41f8a16`)
  - Acceptance:
    - `DomainResponse`, the six responses and `Page` are in `shared`; `ErrorResponse`,
      `InvalidInputResponse` and the `responses=` dicts stay in `rest_api/schemas.py`.
    - The field-tie test moves along.
    - `/openapi.json` unchanged.
  - Verify: as 10
  - Depends on: 10
  - Files: `shared/api_responses.py`, `rest_api/schemas.py`, routers, `rest_api/tests/test_schemas.py`
  - Size: M

- [x] **12: `mcp_server` becomes a package with `main()`** (R4)
  - Acceptance:
    - `server.py`: the server instance, `/health`, `main()`; `read_tools.py`: the three tools,
      code moved unchanged, without the decorator: the server registers them (`add_tool`), so
      the tool modules do not import the server.
    - Importing either module starts nothing; `MCP_TRANSPORT=disabled` still works.
    - Dockerfile copies the package, runs `python -m mcp_server.server`; e2e compose adapted;
      the build command in `docs/deployment.md` corrected (`mcp_server/`, not `mcp-server/`).
  - Verify: rebuild of the stack needed; e2e MCP pins green; stdio: the server started as a
    subprocess (`python -m mcp_server.server`) lists three tools (not tried with the image)
  - Depends on: 8, 9
  - Files: `mcp_server/server.py`, `mcp_server/read_tools.py`, `mcp_server/Dockerfile`,
    `mcp_server/tests/*`, `e2e/compose.yaml`, `docs/deployment.md`
  - Size: M

### Checkpoint C: refactoring done

- [x] SC1: CI set green (1540 passed, 75 skipped); e2e REST and MCP pins green, unchanged since
      checkpoint B (2026-12-02: 80 passed on the rebuilt stack); OpenAPI identical
- [ ] Review with human

## Phase 4: error contract and reads

- [x] **13: one error wrapper** (T1, `874a7bf7`)
  - Acceptance:
    - `mcp_server/wrapper.py`: one wrapper, applied where the server registers a tool. Domain errors propagate with
      `str(error)`; `DatabaseError` and `DatabaseUnavailableError` are logged and replaced by
      the fixed texts, which move from `rest_api/main.py` to `shared`.
    - The three tools lose their `try/except`; an error is `isError` true (D8).
    - Tests at the wrapper, once: not found, already exists, invalid input (all entries),
      database failure without the driver message.
    - Upgrade guide: the changed error shape of the three tools.
  - Verify: `$PY -m pytest mcp_server rest_api`; e2e pins of the error shape adapted
  - Depends on: 12
  - Files: `mcp_server/wrapper.py`, `mcp_server/read_tools.py`, `rest_api/main.py`,
    `shared/domain/errors.py` or a new constants module, tests, upgrade guide
  - Size: M

- [x] **14: `get_projects`, `get_settings`** (T2, `5f2ed21e`; plus `get_settings_by_id`, as REST
  has `GET /settings/{id}`)
  - Acceptance:
    - Paged: `limit` (default 20, max 100, constants of `mcp_server`), `offset`; result
      `Page[ProjectResponse]` / `Page[SettingsResponse]`; filters as REST (`project_id`, `name`).
    - Projects carry their assignments with `id`.
    - `limit=101` and `limit=0` are tool errors (SC6).
    - e2e: each result equals the `data` of the REST route for the same arguments.
  - Verify: `$PY -m pytest mcp_server`; `$PY -m pytest e2e/mcp` after a restart (user)
  - Depends on: 11, 13
  - Files: `mcp_server/read_tools.py`, `mcp_server/tests/test_read_tools.py`,
    `e2e/mcp/test_e2e_mcp_reads.py`
  - Size: M

- [x] **15: `get_status`, `get_raw_files`** (T2, `6d532557`)
  - Acceptance:
    - `get_status`: one page of `StatusResponse`.
    - `get_raw_files`: `created_after`, `created_before`, `instrument_ids`, `project_id`,
      `name_contains`, `limit`, `offset`, `include_metrics` (default false); newest first; no
      `file_info`. Docstring: how a polling caller uses `created_after`.
    - `_with_latest_metrics` of the two old tools uses the join of `shared/queries.py`; their
      results are unchanged (pins of task 9).
    - e2e: equals `GET /raw_files/` for the same filter, with and without metrics.
  - Verify: as 14
  - Depends on: 14
  - Files: as 14, `shared/queries.py` if the filter needs it
  - Size: M

### Checkpoint D: reads

- [x] CI set green (2026-12-02: 1560 passed, 75 skipped); e2e green on a fresh stack
      (2026-12-02: 98 passed, 24 of them MCP; no traceback in the MCP log)
- [ ] By hand with a real client (Claude Code against the e2e port): list projects, page through
      settings, poll raw files with `created_after`
- [ ] Review with human

## Phase 5: T3, key and Mongo user

- [x] **16: spikes, no production code** (2026-12-02; results and decisions: spec D21, D22)

- [x] **17: key check, `get_users`** (`71cfef84`)
  - Acceptance:
    - The key comparison moves from `rest_api/auth.py` to `shared`; REST behaves as before
      (`rest_api/tests/test_auth.py` unchanged and green).
    - A middleware (`mcp_server/middleware.py`, spec D22) refuses a keyed tool unless the request
      carries `Authorization: Bearer <MCP_API_KEY>` (D21), also if no key is configured, and
      before the arguments are validated.
    - `get_users`: keyed, one page of `UserResponse`, active users only.
    - One test over `list_tools()`: exactly the keyed tools refuse a missing, wrong or empty key
      and an unset variable; the open tools do not.
    - stdio (no request): the keyed tools are not refused, the Mongo user is the guard (spec T3).
  - Verify: `$PY -m pytest mcp_server rest_api`
  - Depends on: 13, 16
  - Files: `shared/` (key check), `rest_api/auth.py`, `mcp_server/middleware.py`,
    `mcp_server/read_tools.py`, `mcp_server/tests/test_auth.py`
  - Size: M

- [x] **18: Mongo user, compose, docs** (the switch variable of the destructive tools comes with
  task 19, which reads it)
  - Acceptance:
    - In one commit: `misc/init-mongo.sh` (user with `restApiRole`), `docker-compose.yaml`
      (`mcp-server` uses it; key and switch variables), `envs/*.env`, `e2e/e2e.env`,
      `e2e/compose.yaml`.
    - e2e: with the new user the reads work, a project insert is accepted, a project remove
      refused (as `test_e2e_mongo_role.py` for REST).
    - Upgrade guide: the `mongosh` step for existing databases, marked required.
    - `docs/deployment.md`: client config with the key over the TLS port, the warning for the
      direct port (D11), the sentence of F2 corrected, `MONGO_USER_READ` no longer "used by the
      MCP server".
  - Verify: fresh stack needed (init script); `$PY -m pytest e2e` (user);
    `docker compose -f docker-compose.yaml --env-file envs/local.env config` shows the variables
  - Depends on: 17
  - Files: `misc/init-mongo.sh`, `docker-compose.yaml`, `envs/*.env`, `e2e/*`,
    `docs/deployment.md`, `docs/upgrade_guides/upgrade_from_v0.13.0.md`
  - Size: M

### Checkpoint E: access

- [x] Fresh stack healthy; e2e green (2026-12-02: 106 passed; CI set 1577 passed, 75 skipped)
- [ ] Not verified: `docker compose config` of the main `docker-compose.yaml` with `envs/local.env`
- [ ] Review with human, esp. the `init-mongo.sh` and `docker-compose.yaml` diffs

## Phase 6: T4, write tools

Each of 19–21: protocol tests per tool (happy path, a misspelled key, each domain error, no or
wrong key, audit line also when refused) and differential e2e tests (effect read through REST;
each invalid payload sent to both, REST 404/409/422 ⇔ `isError` with the same field and message).

- [x] **19: registration, audit line, project writes** (`45352073`)
  - Acceptance:
    - `mcp_server/write_tools.py`; without a configured key no write tool is listed (SC4);
      `archive_*` and `delete_*` only with `MCP_ENABLE_DESTRUCTIVE_TOOLS`.
    - A middleware logs tool name, arguments, client address and outcome per write call (D13,
      D22); `main` sets the root logger to INFO, as `shared` leaves it at WARNING.
    - `create_project(new: NewProject)` returns `ProjectResponse`; `archive_project`,
      `delete_project` return a confirmation; `allow_fallback=False`.
    - `destructiveHint` on the tools that archive or delete, `delete_assignment` included.
    - Parity table test added, with the six missing tools as expected failures.
  - Verify: `$PY -m pytest mcp_server`; `$PY -m pytest e2e/mcp` after a restart (user)
  - Depends on: 3, 18
  - Files: `mcp_server/write_tools.py`, `mcp_server/wrapper.py`, `mcp_server/server.py`,
    `mcp_server/tests/test_write_projects.py`, `mcp_server/tests/test_parity.py`,
    `e2e/mcp/test_e2e_mcp_projects.py`
  - Size: M

- [x] **20: settings writes** (`ec558209`)
  - Acceptance:
    - `create_settings(new: NewSettings, archive_previous=False)` returns `SettingsResponse`;
      `archive_settings`, `delete_settings`.
    - Docstrings: a repeated create makes another version (F10); what `archive_previous` does
      if it fails after the create.
  - Verify: as 19
  - Depends on: 4, 19
  - Files: `mcp_server/write_tools.py`, `mcp_server/tests/test_write_settings.py`,
    `mcp_server/tests/test_parity.py`, `e2e/mcp/test_e2e_mcp_settings.py`
  - Size: M

- [x] **21: assignment writes** (`f418d4f5`)
  - Acceptance:
    - `create_assignment(new: NewAssignment)` and `update_assignment_to_latest` return
      `SettingsAssignmentResponse`; `delete_assignment` a confirmation.
    - A test: `excluded_scope` (misspelled) is refused, nothing is written.
    - The known gaps of F9 are pinned as they are, as in the REST e2e.
  - Verify: as 19
  - Depends on: 5, 20
  - Files: `mcp_server/write_tools.py`, `mcp_server/tests/test_write_assignments.py`,
    `mcp_server/tests/test_parity.py`, `e2e/mcp/test_e2e_mcp_assignments.py`
  - Size: M

- [x] **22: parity complete, docs**
  - Acceptance:
    - Parity table test without expected failures: every non-GET REST route has a tool, each
      `new` schema equals the JSON schema of its input type (SC2).
    - `docs/deployment.md`: the tools, the key, the switch. Upgrade guide complete.
    - Every write docstring states its conditions and, where it applies, that it is final.
  - Verify: `$PY -m pytest mcp_server`; docs read once against the tool list
  - Depends on: 21
  - Files: `mcp_server/tests/test_parity.py`, `mcp_server/write_tools.py`, `docs/*`
  - Size: S

### Checkpoint F: complete

- [x] SC1–SC6 met; CI set green (2026-12-02: 1658 passed, 75 skipped); full e2e green on a fresh
      stack (155 passed, 73 of them MCP; no traceback in the MCP log)
- [x] `rest_api` integration tests green (2026-12-02: 72 passed against a fresh MongoDB)
- [ ] Not run: `docker compose config` of the main compose file; a real `mcp-remote` or Claude
      Desktop sending the key; the built image in stdio mode
- [ ] By hand with a real client: create a project and settings, assign, update to latest,
      delete the assignment; without the switch no archive or delete tool is offered
- [x] D12: the differential harness is ported to `mcp_server/tests/integration` (79 tests, in the
      CI integration job); database setup and seed are shared with the REST suite
      (`shared/tests/integration_database.py`, `integration_seed.py`)
- [ ] Review with human
