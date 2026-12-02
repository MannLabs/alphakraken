# MCP server playtest findings

2026-12-02, commit aeb539b8 (branch `upgrade_mcp_server_VI`), e2e stack (`alphakraken-e2e`, http://localhost:18089/mcp).

Method: tool calls by hand, anticipating typical use cases. Code not inspected, so causes are guesses unless stated.

## 1. Bugs

- 1.1. **Dangling assignment.** After `archive_project`, `delete_settings` succeeds for settings still assigned to that project. `get_projects` then lists an assignment whose `settings_id` `get_settings_by_id` cannot find.
=> FIX
- 1.2. **Impossible resource values accepted.** `create_settings` stored `slurm_time="99:99:99"` and `slurm_mem="0G"`; only the pattern is checked.
=> ignore
- 1.3. **`software` is not checked.** `software="bar"` was stored, while runner, software type and metrics type are validated.
=> FIX
- 1.4. **`get_available_instruments` returns `[]`**, although `create_assignment` knows 8 instrument IDs. `get_status` is empty too, so this may be only an unseeded status collection in e2e.
=> CHECK

## 2. Missing for typical use cases

- 2.1. **"Which files failed?"** `get_raw_files` has no `status` filter; the only way is paging through everything.
=> ADD, check also REST API
- 2.2. **"What can I enter?"** No tool or schema enum lists valid software types, metrics types, runners or scopes. They are learned from error messages, one error per call (5 calls for one valid `create_settings`).
=> DISCUSS
- 2.3. **Compact raw file output.** Each file is about 600 characters, mostly nulls, and `id` duplicates `original_name`; a 100-file page is large. The old tool has `only_basic_metrics`, the new one has nothing similar.
=> make more token efficient
  - Drop nulls. Most of a raw file entry today is "field": null; omitting them (pydantic exclude_none) costs nothing in information if the tool description lists the fields.
  - Drop duplicates. Send original_name only when it differs from id, and leave project_id out of each assignment nested under its project.
  - fields parameter. The caller names the fields it wants, with a compact default (id, instrument_id, status, created_at) and the full record on request.
  - Filters. A status filter (finding 2.1) removes the main reason to page through everything.
  - for big raw_file results, use MCP resource_link.

- 2.4. **Editing.** A project's name, description and owner cannot be changed, and an assignment's scopes only by delete and re-create.
=> BY DESIGN
- 2.5. **Metrics context.** Metrics carry no units, no timestamp and no settings ID (only inside `output_path`).
=> add timestamp and settings ID
- 2.6. **Undocumented rule.** "At least one of fasta and speclib" for alphadia is not in the tool description.
=> mark this rule for removal

## 3. Inconsistencies

- 3.1. **Three overlapping raw file tools.** `get_raw_files_by_names` and `get_raw_files_for_instrument` differ from `get_raw_files` in three ways:
  - response shape: `{"result": [...]}` with `raw_file.name` instead of the paged envelope with `id`
  - time format: `+00:00` instead of `Z`
  - fields: no `project_id`
=> how to best unify?
- 3.2. **Missing names dropped silently.** `get_raw_files_by_names` returns nothing for a name it cannot find, with no hint which one.
=> OK
- 3.3. **"inactive" still leaks.** Error texts say `not active (status 'inactive')`, while other errors say "is archived".
=> FIX
- 3.4. **"Unlink" in an error.** The duplicate-assignment error says "Unlink the existing assignment"; the tool is `delete_assignment`.
=> FIX
- 3.5. **Internal names leak.**
  - `created_at_` / `updated_at_` with trailing underscore
  - the unexplained `number` field next to `version` on settings
  - "not a valid ObjectId" for a bad assignment ID
=> document that created_at_/updated_at are DB internal, explain `number`, wrap "not a valid ObjectId"
- 3.6. **Silent empty results.** `created_after` later than `created_before`, an unknown instrument ID, and an unknown project ID all return an empty page without a hint.
=> add to docstring
- 3.7. **Software type can change between versions.** `play_claude` v1-v2 were alphadia, v3 msqc, accepted without comment. This may be intended.
=> check the webapp, do we need a global validation rule?
- 3.8. **Pydantic noise.** Every validation error carries a `For further information visit https://errors.pydantic.dev/...` line.
=> drop this

## 4. Worked well

- 4.1. Domain error messages name the valid values (scopes, runners, metrics types per software type).
- 4.2. Path traversal in file names and shell characters in `config_params` are rejected.
- 4.3. The finality rules (archived cannot be deleted, deleted project ID stays blocked) behaved as described.
- 4.4. `created_after` accepts a date-only value.

## 5. Not tested

- 5.1. Calls without or with a wrong API key (the client header was fixed).
- 5.2. Metrics on realistic data: none of the 200 production-sample files has metrics and all are in `monitoring_acquisition`; only 2 synthetic files have any.
- 5.3. The write log lines.

## 6. Leftovers in the e2e database

- 6.1. Archived project `PLAY1` (2 assignments), archived settings `play_claude_v1`, and blocked ID `PLAY2` remain; they cannot be removed through the tools and go away at the next restart.
- 6.2. They may disturb e2e tests that count totals; not checked.

## 7. Outcome

2026-12-02, branch `upgrade_mcp_server_VIII`, commits a83533d8..a8eecd9e.

| Finding | Outcome |
|---|---|
| 1.1 | Deferred. Unchanged: settings can be deleted while an archived project has them assigned. |
| 1.2 | Ignored. |
| 1.3 | Documented only: `create_settings` says that `software` is not checked. |
| 1.4 | Checked, no bug: the e2e seed has no status entries; the tool lists the instruments that have a status. |
| 2.1 | `statuses` of `get_raw_files`; `status` of REST `GET /raw_files/`. |
| 2.2 | New tool `get_options`: software types with metrics types and default resources, runners, scopes. |
| 2.3 | Results leave out fields without a value; `get_raw_files` has `fields` (default: 4 fields). Not done: duplicates, `resource_link`. |
| 2.4 | By design. |
| 2.5 | Metrics carry `settings_id` and `created_at` (REST too). Units: not done. |
| 2.6 | Rule marked with a TODO for removal. |
| 3.1 | The two old tools are removed; `get_raw_files` has `ids` and `gradient_length` (filtered before paging). |
| 3.2 | OK as is; now stated in the description of `ids`. |
| 3.3 | "is archived" / "are archived". |
| 3.4 | "Delete the existing assignment and create it again with the merged scopes." |
| 3.5 | Explained in the tool descriptions; a malformed assignment ID is "not found" (REST: 404). |
| 3.6 | In the tool descriptions. |
| 3.7 | Rule for every client: a new version keeps the software type of its name. The webapp had it in its form only. |
| 3.8 | Dropped. |

## 8. Second playtest

2026-12-02, commit 8122f6dd (branch `upgrade_mcp_server_VIII`), `mcp-server` container recreated before the calls.
The database held the synthetic seed (4 raw files) and leftovers of an e2e test run; no production sample.

### 8.1. Re-check of the first round

| Finding | Seen now |
|---|---|
| 1.1 | Still there: `PLAY3` archived, `delete_settings play_two_v1` succeeded, `get_projects` lists the assignment to the deleted settings. |
| 1.3 | Not re-tested with a nonsense value. |
| 2.1 | Works: `statuses=["quanting_failed"]` returned the one failed file. |
| 2.2 | Works: `get_options` lists software types with metrics types and defaults, runners, scopes. |
| 2.3 | Works: default is 4 fields, `["*"]` gives all, fields without a value are left out. See 8.2.1. |
| 2.5 | Works: each metrics entry has `settings_id` and `created_at`. |
| 3.1 | Works: `ids` and `gradient_length` replace the two old tools. See 8.2.2 and 8.2.3. |
| 3.3 | Works: "Project 'E2EINACTIVE' is archived.", "Settings ... are archived." |
| 3.4 | Works: "Delete the existing assignment and create it again with the merged scopes." |
| 3.5 | Works: malformed assignment ID gives "No settings assignment not-an-id". |
| 3.7 | Works: a msqc name refused a skyline version. See 8.2.4. |
| 3.8 | Works: no pydantic URL; two input errors were reported in one call. |

### 8.2. New findings

- 8.2.1. **Rows without identity.** `fields=["size"]` returned `[{}, {"size": 3000000}]`: `id` is not added, and a row whose value is missing becomes `{}`. `fields=[]` returns `{}` for every row instead of the default fields.
- 8.2.2. **`gradient_length` with only `created_before` is always empty.** Without `created_after` the search starts 30 days ago; `created_before=2026-02-01` then gives an empty page without a hint, although a file with that gradient length exists in that range.
- 8.2.3. **`gradient_length` is not range-checked.** `-5` is accepted and returns an empty page.
- 8.2.4. **Software type rule can be bypassed.** After the only version of `play_two` (msqc) was deleted, `play_two_v2` was created as skyline. The deleted `play_two_v1` is still referenced by an archived project (8.1, finding 1.1).
- 8.2.5. **Two answers to "which instruments exist".** `get_available_instruments` returned `E2E2087BD` (it has a status entry); `create_assignment` rejects that ID as an unknown scope, and `get_options` lists 8 other instrument IDs. In e2e the status entry comes from a test; whether production can diverge the same way was not checked.
- 8.2.6. **`get_available_instruments` keeps the old style.** It still answers `{"result": [...]}` instead of the paged envelope and has the old `Returns: list[dict[str, Any]]` description.
- 8.2.7. **Statuses cannot be looked up.** `statuses=["failed"]` returns an empty page (documented). The tool description names three statuses as examples; neither it nor `get_options` lists all of them.
- 8.2.8. **Metrics cannot be narrowed.** `fields` rejects `metrics`, and `include_metrics` always returns every key of every metrics type. The removed tool had `only_basic_metrics`. Size on real alphadia metrics was not measured (no such data in the database).
- 8.2.9. **`created_at` has two meanings.** On a raw file it is when the instrument created the file, inside `metrics` it is when the metrics were stored. Documented, but easy to confuse.
- 8.2.10. **Combined error text.** Two domain errors are joined as `...'zeno2'].; Settings ... are archived.` (".;").
- 8.2.11. **e2e seed only:** the synthetic metrics carry `settings_id="e2e_seed_v1"`, which does not exist and contradicts their `output_path` (`.../e2e_fallback_v2`).

### 8.3. Worked well

- 8.3.1. Unknown field names are rejected with the list of known ones.
- 8.3.2. `owner_email` is matched case-insensitively and stored in the user's spelling.

### 8.4. Limits of this round

- 8.4.1. The client session kept the tool schemas from before the container was recreated. The new parameters (`statuses`, `ids`, `gradient_length`, `fields`) were taken from `mcp_server/read_tools.py` and passed anyway; the new tool descriptions of the other tools were not read.
- 8.4.2. Still not tested: calls without or with a wrong API key, realistic metrics, the write log lines.

### 8.5. Leftovers in the e2e database

Archived project `PLAY3` with one assignment to the deleted `play_two_v1`; deleted `play_two_v2`. Gone at the next restart.
