# Spec: MCP server write parity with the REST API

Written 2026-11-20 on `rest_api_writes_X` (commit `ce12690a`).

## Objective

The MCP server offers what the REST API offers: the reads of projects, settings, users and
status, and the nine writes on projects, settings and their assignments. Both call `shared.db`,
which holds the rules; route and tool stay thin adapters.

Today: REST has 16 routes, MCP has 3 read tools (`get_available_instruments`,
`get_raw_files_by_names`, `get_raw_files_for_instrument`).

## Findings that shape the work

Checked on mcp 1.13.0 unless stated. The server runs mcp 2.3.0 since 2026-12-02 (D19): F1 and
F12 hold there (re-run), F6 and F8 changed as noted, the others were not re-run.

- F1. A tool with flat parameters silently drops an unknown argument (`descriptio="x"` is
  ignored). A tool taking the input type (`new: NewProject`) rejects it (`extra_forbidden`) and
  publishes the constraints (`maxLength`, `additionalProperties: false`) in its input schema.
- F2. The MCP server has no access control. nginx proxies 8089 with TLS but without
  `auth_basic` (`misc/nginx.conf:150`); the service also publishes 8089 directly, plain HTTP,
  and `docs/deployment.md:531` tells clients to use that with `--allow-http`.
  `docs/deployment.md:164` claims it has its own access controls. It runs as the read-only
  Mongo user.
- F3. Archive and delete are final. An LLM can call them on a hallucinated or injected
  instruction; nothing records the caller.
- F4. The read tools catch every exception and return `[{"error": ...}]` with `isError` false,
  including the driver message that `rest_api/main.py` logs instead of returning. A raised
  domain error arrives as `isError` true with `str(error)`.
- F5. Compose polls `/health` on 8089; the server serves only `/mcp`.
- F6. The SDK reports an invalid argument in pydantic's raw multi-line form, not as
  `<field>: <message>`. It is raised before the tool function runs, so the tool cannot reformat
  it. On mcp 2.3.0 only pydantic's `ValidationError` and the SDK's `ToolError` reach the client
  with their text; any other exception reads `Error executing tool <name>` (cf. D19, D20).

- F7. A list sent as a JSON string is accepted (`scopes='["*"]'` becomes `["*"]`). Harmless;
  tests send real lists. (From `ignore/MCP_WRITES_LEARNINGS.md` 4.6, not re-run.)
- F8. On mcp 1.13.0, in stateless mode, every request logged a `ClosedResourceError` traceback
  (32 of 32 on the e2e stack, `BOYSCOUT_2026-12-02.md`, 1). Gone with mcp 2.3.0 (0 of 18).
- F9. Known `shared.db` gaps that MCP will surface, not fixed here: a malformed assignment id
  gives `InvalidInputError` with an ObjectId message (`BOYSCOUT_2026-11-19.md`, 4);
  `update_to_latest` gives `NotFoundError` for an assignment whose settings are gone.
- F10. A retried `create_settings` creates another version.
- F11. Context cost (`ignore/MCP_WATCH_COST_NOTES.md`, 2026-11-11): a watch polling the raw
  file tools cost about 110k tokens per check, as the finest filter is one day, each call
  covers one instrument and nothing limits a result; one instrument's day exceeded the
  tool-result limit. `shared.db.raw_files` already offers `created_after`, `instrument_ids`,
  `limit`, `offset` and newest-first order.
- F12. A tool returning a pydantic model sends the result twice: as indented JSON text and as
  `structuredContent`, both with the null fields. Which of the two a client hands to its
  model is not checked.

F2, F4, F5: `BOYSCOUT_2026-11-20.md`, 3–5.

## Decisions

- D1 (you, 2026-11-20). The write functions of `shared.db` take the built input type; this
  refactoring comes first (R1).
- D2. MCP calls `shared.db` directly, not the REST API over HTTP.
- D3. A write tool takes the input type as one argument `new` (F1), never flat parameters.
- D4. `allow_fallback=False` for every MCP write, as in REST.
- D5 (you, 2026-11-20). The key is checked inside the write tools and `get_users`; the other
  reads stay open, as in REST. Accepted: the check runs after FastMCP's argument validation, so
  a caller without the key sees argument errors first (unlike REST since review 1.3).
- D6 (you, 2026-11-20). The new tools return the REST response models. The three existing
  tools keep their LLM shape (`_format`, whitelist).
- D7 (you, 2026-11-20). The new list tools are paged like REST: `limit`, `offset`, result
  `Page[T]`.
- D8 (you, 2026-11-20). The three existing tools report errors as tool errors (T1), a
  client-visible change.

- D9 (you, 2026-11-20). All REST reads become tools. `create_project`, `create_settings`,
  `create_assignment`, `update_assignment_to_latest` and `delete_assignment` are registered
  when a key is configured; archive and delete of projects and settings only if an additional
  env variable is set.
- D10 (you, 2026-11-20). The MCP server gets its own Mongo user with `restApiRole`.
- D11 (you, 2026-11-20). The docs point clients to the TLS port of nginx and warn against the
  direct port for writes; the direct port stays published.
- D12 (you, 2026-11-20). Whether the differential harness is kept, e.g. as integration tests
  like `rest_api/tests/integration`, is evaluated after T4.
  Decided 2026-12-02: it is kept as `mcp_server/tests/integration`, tracked and in CI: the MCP
  server and the REST API in one process against a real MongoDB, every tool compared with REST.
  `e2e/mcp/` stays for what needs the real stack (image, Mongo user, network).
- D13 (you, 2026-11-20). Audit trail: the tool wrapper of `mcp_server` logs one line per write
  tool call with tool name, arguments and outcome (ok or the error), plus the client address
  (`X-Real-IP`) if the T3 spike shows the request is readable inside a tool. `shared.db` is
  unchanged. Not logged: a call that FastMCP's argument validation refuses (F6), as the
  wrapper never runs.
- D14 (you, 2026-11-20). A new paged tool `get_raw_files` mirrors `GET /raw_files/`; the two
  existing raw file tools stay unchanged.
- D15 (you, 2026-11-20). The list tools return the full REST models; `get_raw_files` returns
  metrics only with `include_metrics=true` (default false, unlike REST).
- D16 (you, 2026-11-20). Paging of the MCP list tools: default limit 20, maximum 100.
- D17 (you, 2026-11-20). Token efficiency is not a goal of this spec; it is tuned later
  against real data. D14–D16 are the only measures here. Deferred: F12, a compact result
  mode, the length of docstrings and schemas.
- D18 (you, 2026-11-26). Superseded by D20. `InputModel.__init__` was overridden plainly;
  pydantic then calls it on every validation, so a REST body and a tool argument failed with
  `InvalidInputError` too.
- D19 (you, 2026-12-02). The MCP server uses mcp 2.3.0 (`MCPServer`, formerly `FastMCP`).
  Consequences for the later slices:
  - A tool reports an anticipated failure by raising the SDK's `ToolError`; its message
    reaches the client. Any other exception is logged with its traceback and the client gets
    only `Error executing tool <name>`. So the wrapper of T1 turns the domain errors into
    `ToolError`, and a database failure can no longer leak the driver message.
  - `tool(annotations=...)` exists, so `destructiveHint` is available (T4).
  - Tests connect with `Client(mcp)` in-process and `Client(url)` over HTTP, both public API.
- D20 (you, 2026-12-02). The `__init__` override of `InputModel` carries pydantic's internal
  `__pydantic_base_init__` mark. Building an input type directly raises `InvalidInputError`;
  a REST body or tool argument validated by the framework fails with pydantic's
  `ValidationError`. REST behaves as before R1. An invalid field in a write tool's `new`
  reaches the client with field names and messages in pydantic's raw form (F6). A test guards
  the mark: without it, the behaviour falls back to D18.
- D21 (you, 2026-12-02). The key travels as `Authorization: Bearer <key>` (Q2). Per their
  documentation `mcp-remote`, Claude Code and the claude.ai connectors can send it; not tried.
- D22 (you, 2026-12-02). Key check and audit line live in one server middleware of the SDK, not
  in the tool wrapper. It refuses a keyed tool without the key before the arguments are
  validated, and sees the outcome of every call, also one rejected at argument validation.
  This supersedes the drawback accepted in D5 and the blind spot of D13. The SDK marks the
  middleware hook as provisional: an mcp minor upgrade may require adapting it.
- Spike results of task 16 (mcp 2.3.0, stateless streamable-http, in-process): a tool reads
  the request headers through its context, `X-Real-IP` included; a middleware reads them
  before validation; over stdio and in-process there is no request, so no headers.
- D23 (you, 2026-12-02, after the playtest, cf. `MCP_PLAYTEST_FINDINGS.md`). This supersedes
  D6 (results equal REST), D8 (the old tools stay) and D17 (token efficiency deferred):
  - Every tool result leaves out the fields without a value.
  - `get_raw_files_by_names` and `get_raw_files_for_instrument` are removed. `get_raw_files`
    takes `ids`, `statuses`, `gradient_length` (filtered before paging, so all matches of the
    other filters are read; without `created_after` only those of the last 30 days) and
    `fields` (default `id`, `instrument_id`, `status`, `created_at`).
  - `get_options` lists software types, metrics types, runners and scopes.
  - Rules for every client: a new version of settings keeps the software type of its name.
    `software` stays unchecked. Finding 1.1 (settings deleted while assigned to an archived
    project) is deferred.

## Slices

One commit per slice. R = refactoring without behaviour change, T = feature.

### R1. Write functions take the input type

As in `design_docs/WRITE_INPUT_TYPES_DESIGN.md`, sections 1–3, in its order of work:

| Write | New signature |
|---|---|
| `alerts.add_suppression` | `add_suppression(new: NewSuppression)` |
| `users.add` | `add(new: NewUser)` |
| `users.update` | `update(email: str, changes: UserUpdate)` |
| `projects.add` | `add(new: NewProject, *, allow_fallback: bool)` |
| `settings.create` | `create(new: NewSettings, *, archive_previous: bool = False)` |
| `project_settings.assign` | `assign(new: NewAssignment, *, allow_fallback: bool)` |

- `InputModel.__init__` raises `InvalidInputError` (D20); `parse` goes away.
- The catches of the design doc apply: `UserUpdate.messenger_id` required again,
  `NewUser.messenger_id` with a default; `raw_files.update` builds `RawFileUpdate` itself.
- ❗ Deviation from the design doc: `NewAssignment` gets no defaults for its lists. REST requires
  all four today; the webapp passes them explicitly.
- REST routes pass the body: `project_store.add(new, allow_fallback=False)`.
- `shared/tests/db/test_write_signatures.py` goes; rule 1 of the caller note in
  `shared/db/__init__.py` goes, rule 2 states F1.

Done when: CI set green, e2e REST suite green, no client-visible change in REST or webapp.

### T0. Harness and health route

Before any change to `mcp_server/`, so that R2–R4 are checked against it.

- `/health` through `@mcp.custom_route` (F5).
- `mcp-server` service in `e2e/compose.yaml`, and e2e tests of the three existing tools over
  streamable-http, pinning their present results.
- Protocol-level unit tests of the three tools (cf. Testing strategy).

### R2. Composed reads move to `shared`

- `rest_api/service.py` → `shared/queries.py`.
- `get_raw_files_with_metrics` takes `limit` and `offset`, not the FastAPI `Pagination`.

### R3. Response models move to `shared/api_responses.py`

- `DomainResponse`, the six responses and `Page` (D7); they need only pydantic.
- `ErrorResponse`, `InvalidInputResponse` and the `responses=` dicts stay in `rest_api`.
- The test tying the fields of each response to its domain type moves along.

### R4. `mcp_server` becomes a package with `main()`

- Importing the module no longer starts the server; `MCP_TRANSPORT=disabled` stays a valid value.
- The Dockerfile copies the package and runs `python -m mcp_server.server`.
- Layout; R4 creates `server.py` and `read_tools.py`, the later slices add the rest:

| Module | Content | Slice |
|---|---|---|
| `mcp_server/server.py` | the server instance, registration of the tools, `/health`, `main()` | R4 |
| `mcp_server/read_tools.py` | the three existing tools; later `get_projects`, `get_settings`, `get_users`, `get_status` | R4, T2 |
| `mcp_server/wrapper.py` | the one tool wrapper: error mapping | T1 |
| `mcp_server/middleware.py` | key check and audit line for every tool call (D22) | T3, T4 |
| `mcp_server/write_tools.py` | the nine write tools, registered per D9 | T4 |

- Two tool modules, not one per resource as the REST routers: about 600 lines of tools in all.

### T1. One error mapping

- One wrapper for all tools: `NotFoundError`, `AlreadyExistsError` and `InvalidInputError`
  become the SDK's `ToolError` with `str(error)`, i.e. the `<field>: <message>` entries of
  `shared.domain.inputs.message`; `DatabaseError` and `DatabaseUnavailableError` become a
  `ToolError` with the fixed texts of `rest_api/main.py`, which move to `shared` (D19).
  Tested once at the wrapper, not per tool.
- ❗ Client-visible (D8): the three existing tools report an error as `isError` true, no longer
  as `[{"error": ...}]`. Into the upgrade guide in this slice.

### T2. Read tools

- `get_projects` (with assignments and their ids) and `get_settings`, paged (D7);
  `get_settings_by_id` for `GET /settings/{id}` (a project by id is the filter of `get_projects`);
  `get_users` and `get_status` on one page (`Page.of_all`), as in REST.
- `_with_latest_metrics` uses the join of R2; only the gradient filter and `_format` remain.
- `get_users` needs the key, as `GET /users/`.
- `get_raw_files` (D14): `created_after`, `created_before`, `instrument_ids` (optional list),
  `project_id`, `name_contains`, `limit`, `offset`, `include_metrics` (D15); newest first.
  No `include_file_info`: `file_info` can be large.
- Its docstring tells a polling caller to pass the newest `created_at` it has seen as the next
  `created_after` (inclusive, so that file comes again). No server time in the result.
- Limits as constants of `mcp_server` (D16), not those of `rest_api/dependencies.py`.

### T3. Key check and Mongo user

- The key comparison moves from `rest_api/auth.py` to `shared`.
- A middleware (D22) refuses a keyed tool unless the request carries the key (D21).
- stdio has no request: the Mongo user is the guard there.
- One test over all tools, generated from `list_tools()`: exactly the keyed tools refuse a
  missing, wrong or empty key and an unset key variable.
- In this one slice: the env variables of the new Mongo user (D10) and the key,
  `docker-compose.yaml`, `misc/init-mongo.sh`, `envs/`. Split, a fresh database gets a user
  with an empty name (REST Q-T4.1).
- Upgrade guide (`upgrade_from_v0.13.0.md`): an existing database needs the Mongo user by hand;
  marked "required", as the server connects with it for the reads too.
- `docs/deployment.md`: client config with the key; correct the sentence of F2.

### T4. Write tools

| Tool | `shared.db` call |
|---|---|
| `create_project(new: NewProject)` | `projects.add` |
| `create_settings(new: NewSettings, archive_previous: bool = False)` | `settings.create` |
| `create_assignment(new: NewAssignment)` | `project_settings.assign` |
| `update_assignment_to_latest(assignment_id)` | `project_settings.update_to_latest` |
| `delete_assignment(assignment_id)` | `project_settings.unassign` |
| `archive_project(project_id)`, `delete_project(project_id)` | `projects.archive`, `.delete` |
| `archive_settings(settings_id)`, `delete_settings(settings_id)` | `settings.archive`, `.delete` |

- Creating tools return the response model, the others a confirmation.
- Registration per D9; the tools that archive or delete carry the `destructiveHint`
  annotation, `delete_assignment` included, although it needs no switch.
- The docstring is what the LLM reads: each states its conditions (e.g. "active only"), that
  archive and delete are final, what `archive_previous` does if it fails after the create, and
  that repeating `create_settings` creates another version (F10).
- The audit middleware logs each write tool call and its outcome (D13, D22).
- One resource per commit: projects, settings, assignments.

## Testing strategy

### Temporary harness: differential e2e

- `mcp-server` service in `e2e/compose.yaml` (streamable-http, own host port, key from `e2e.env`).
- `e2e/mcp/`: tests using the `mcp` client, with the cases of `e2e/rest_api/test_e2e_*.py`.
- Oracle: after each MCP write the result is read through REST. Each invalid payload is sent to
  both: REST 404/409/422 ⇔ `is_error`, naming the same field and message (substring, cf. F6).
- Arguments are sent as real lists and objects, not JSON strings (F7).
- Its fate is decided after T4 (D12).

### Parity table

One test: every non-GET REST route has a tool, and the `new` schema of each write tool equals
the JSON schema of its input type.

### Protocol tests (permanent, `mcp_server/tests/`)

- Through `create_connected_server_and_client_session`, stores patched; the present tests call
  the Python functions and so bypass FastMCP's argument handling (F1).
- Per write tool: happy path, a misspelled key, each domain error, no or wrong key.
- A database failure returns the fixed text, never the driver message.
- A write tool call is logged with its outcome, also when it is refused (D13).

## Commands

```bash
/Users/mschwoerer/miniconda3/envs/alphakraken/bin/python -m pytest shared webapp airflow_src rest_api mcp_server
e2e/restart.sh
/Users/mschwoerer/miniconda3/envs/alphakraken/bin/python -m pytest e2e
```

The e2e stack needs Docker, i.e. it runs outside the sandbox.

## Boundaries

- Always: tools pass the input type on unchanged; `allow_fallback=False`; a misspelled-key test
  per write tool.
- Ask first: any change of a rule in `shared.db`; new dependencies; another `mcp` version bump.
- Never: flat parameters on a write tool; a driver message in a tool result; user management
  (`users.add`, `users.update`) or pipeline writes as tools.

## Success criteria

- SC1. R1–R4 change no response of REST, webapp or the three existing tools.
- SC2. Every non-GET REST route has a tool; the parity table test passes.
- SC3. The differential e2e suite passes on a fresh stack.
- SC4. Without a configured key no write tool is listed; with a wrong key a write is refused.
- SC5. The `mcp-server` container reports healthy.
- SC6. No list tool can return more than 100 records; a call without `limit` returns at most 20.

## Open questions

None.
