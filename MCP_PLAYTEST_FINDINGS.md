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
