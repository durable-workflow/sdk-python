The files are what Server 3.77.1 returned for
`GET /api/workflows/{id}/runs/{run}/history/export`, byte for byte.
`provenance.json` has their hashes. Never change them: tests change parsed copies.

| File | The run |
| --- | --- |
| `waiting.json`, `completed.json` | One activity, then a wait for a signal. The memo has a number, `2.0`, an empty map and an empty list. The result has empty and numbered maps |
| `unicode_waiting.json`, `unicode_completed.json` | The same with characters outside of ASCII in the input, the memo's name and its values |
| `turns_closed.json` | `?schema_version=3` of a run with three workflow tasks, from a Server with `DW_WORKFLOW_TURN_ENROLLMENT=1` |
| `turn_open.json` | The same while a worker holds the first task |
| `pruned.json` | The run of `completed.json` after the Server's retention pass. Its closing time was set back in the database |
