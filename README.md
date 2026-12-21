# airflow-provider-dreamhub

Apache Airflow provider for [Dreamhub](https://dreamhub.ai). Move Dreamhub data in and out of your pipelines:

- **Extract** records of the main entities, activities included, with a filter, to NDJSON or CSV, locally or in object storage
  (S3, GCS, Azure, through Airflow's `ObjectStoragePath`), then load the file into your warehouse.
- **Load** records in bulk: create, update, upsert or delete, with a per-record report of what failed and why.
- **Call** any other Dreamhub API endpoint.

Rate limits are handled for you: when Dreamhub answers `429`, the task waits as long as the API asks (up to
5 minutes per wait, 5 times by default) and continues instead of failing.

Works with Airflow 2.9+ and Airflow 3, on Python 3.10 or later.

## Install

```bash
pip install airflow-provider-dreamhub
```

Or pin a release straight from GitHub:

```bash
pip install "airflow-provider-dreamhub @ git+https://github.com/dreamhub-ai/airflow-provider-dreamhub@v0.1.1"
```

To write to S3 or GCS, also install the matching Airflow provider (`apache-airflow-providers-amazon` or
`apache-airflow-providers-google`) or the `s3fs` / `gcsfs` filesystem.

## Connect to Dreamhub

1. Create a Dreamhub user for the integration and give it a role with only the permissions your pipelines need
   (read-only for extracts).
2. Sign in to Dreamhub as that user and open **Settings → API Keys**. Generate a key and copy it.
3. In Airflow, create a connection of type **Dreamhub** (`dreamhub_default` is the name the operators use by
   default):
   - **API base URL**: `https://crm.dreamhub.ai/api/v1` (leave empty for this default)
   - **API token**: the key from step 2

   Or as an environment variable:

   ```bash
   export AIRFLOW_CONN_DREAMHUB_DEFAULT='{"conn_type": "dreamhub", "password": "<your key>"}'
   ```

   Optional extras: `{"timeout": 60, "max_retries": 5, "max_retry_wait": 300}`: request timeout in seconds,
   how many times a rate-limited or failed request is retried, and the longest single wait for a rate limit
   in seconds.

The API token is only ever sent to the API base URL: operators refuse an endpoint or entity that is an
absolute URL or contains `..`.

Keys expire. Note the expiry date shown on the API Keys page and replace the key in the Airflow connection
before then.

## Extract

```python
from dreamhub_airflow.operators.extract import DreamhubExtractOperator

DreamhubExtractOperator(
    task_id="extract_contracts",
    entity="contracts",
    filters={"status": [1, 2]},
    output_path="s3://my-bucket/dreamhub/contracts/{{ ds }}.ndjson",
    storage_conn_id="aws_default",
)
```

The task returns `{"path": ..., "count": ...}`. Records are streamed to the file page by page and never pass
through XCom.

| Parameter | Meaning |
|---|---|
| `entity` | `companies`, `deals`, `leads`, `people`, `contracts`, `revenue_items`, `tasks`, `partners`, `users` or `activities` |
| `filters` | A Dreamhub filter, e.g. `{"status": 1, "amount": {"gte": 50000}, "region": ["EMEA", "NA"]}`. Custom fields can be filtered by their key. |
| `output_path` | Local path or object-storage URI. Templated. |
| `file_format` | `ndjson` (default) or `csv` |
| `fields` | Keep only these fields, in this order |
| `include_additionals` | Also return the fields from the additional fields tab |
| `neutralize_formulas` | CSV only. Values a spreadsheet would run as a formula (starting with `=`, `+`, `-`, `@`) get a leading `'`. On by default; set `False` when the file goes to a warehouse. |

**Completeness.** A read fails instead of producing a partial file: if the number of records the API reports
changes during the read, or the rows read do not add up to it, the task raises `DreamhubConsistencyError` and
leaves `output_path` as it was. Run the task again; to have Airflow do that for you, set `retries` on the task
or in the DAG's `default_args` (the examples use `{"retries": 2}`). The check compares counts: a record added
and another removed between two page requests leave the count unchanged, so the read cannot see that pair.
Extract a table that changes while it is read at a quiet time, or read it twice and compare.

**Activities.** `entity="activities"` reads every activity in the account that matches `filters` (calls,
emails, meetings, notes and the rest), for example `{"type": [1, 2]}` for calls and emails. To read one
record's activities instead, use the hook with `entity="companies/<id>/activities"`, or `DreamhubApiOperator`
with `method="post"` and an endpoint such as `companies/<id>/activities/filter` (see
[Other endpoints](#other-endpoints)). The operator treats every POST as a write and does not retry it on gateway
errors; this one only reads, so add `retry_writes=True` to have it retried. Activities of a company your Dreamhub
user is not allowed to see are not returned, as with every other entity.

## Load in bulk

```python
from dreamhub_airflow.operators.bulk import DreamhubBulkOperator

DreamhubBulkOperator(
    task_id="update_usage",
    entity="companies",
    operation="update",
    input_path="s3://my-bucket/usage/{{ ds }}.ndjson",
    storage_conn_id="aws_default",
    match_field="account_number",  # a field on the Dreamhub company, custom fields included
)
```

| Parameter | Meaning |
|---|---|
| `operation` | `create`, `update`, `upsert` or `delete` |
| `records` / `input_path` | The records: a list of objects (e.g. `task.output` of an upstream task, or a JSON array rendered from XCom), or an NDJSON/CSV file. In CSV every value is text and an empty cell is null. |
| `input_format` | `ndjson` (default) or `csv` |
| `match_field` | For `update`, `upsert` and `delete`: find each record's Dreamhub id by this field instead of requiring an `id`. Values are compared as text, so `"42"` from a CSV file matches a stored `42`. A value no record holds fails that record (`update`, `delete`) or creates a new record (`upsert`); a value held by several records, or an empty value, fails that record. An `upsert` with `match_field` updates each matched record with the values you send, as `update` does. |
| `override` | `False` (default): a null in your data never clears a stored value. `True`: nulls are written. |
| `match_existing` | `upsert` only. Records without an id are matched to an existing record before a new one is created: people by email; companies by the domain of their `website` first, and by exact name when the record has no usable `website` or no company has that domain (see the notes). Other entities, leads and deals included, are always created. Default `True`. With `match_field`, this applies only to the records `match_field` did not match. |
| `batch_size` | Records per API request, 1 to 500 (default 200) |
| `fail_on_partial` | Fail the task when any record failed (default `True`) |
| `results_path` | Also write the full result, with every failure and its reason, to this path |

The task returns `{"operation", "succeeded", "failed", "succeeded_ids", "failures"}`. Each failure has a `key`,
the record's Dreamhub id or its position (0-based) in your data, and the `error`. One exception: an `upsert`
with `match_existing=True` reports a new record Dreamhub could not create as `new record <n> of the batch
starting at <position>`, because Dreamhub matched some records of that batch to existing ones first.

The task log lists only the keys of failed records and never per-record reasons, and an API error in the
log names only the HTTP status and, for rejected input, the fields and error types. A key is the `id` from your
input when the record has one, logged as written: if your ids could hold personal data, protect the task logs
like that data. Set `results_path` to keep the reasons when the task fails; with `fail_on_partial=True` the
raised `DreamhubRecordsFailedError` also carries the full result as `summary` (for an `on_failure_callback`).
The reasons are Dreamhub's own messages; a validation message can quote the value it rejected, so treat the
results file, the task's return value and that `summary` like the data you load.

Notes:

- `update` with `override=False` writes every non-null value you send. `upsert` without `match_field` follows
  Dreamhub's upsert: with `override=False`, a record that has an `id` or that Dreamhub matches on its natural
  keys gets only its empty fields filled; values already stored are kept. `upsert` with `match_field` sends the
  records it matched as an `update` (so the values you send replace stored ones, and with `override=False` a
  null still never clears one) and upserts only the records it did not match. The update is sent first, so
  `succeeded_ids` lists the matched records before the new ones, and a run that stops during the update
  leaves every new record not attempted.
- How `match_existing` finds a company: the domain of the record's `website` is compared with the domains
  of existing companies (the same domain or a subdomain of it, either way). The record is matched by name,
  exact apart from upper and lower case, when no company has that domain, and also when it has no usable
  `website` (none, one that is not a domain, or a free mail domain such as gmail.com). A name that several
  companies share matches none of them, and neither does a domain shared by too many companies to compare; the
  record is then created as a new company. People are matched on email alone. Leads, deals and every other entity are
  never matched: an `upsert` without an `id` (or a `match_field` match) creates them, so load those with
  `match_field` when a run may be repeated.
- A request that may already have been applied is never resent automatically. If the run stops part-way,
  what was written and what failed before it stopped is logged and written to `results_path`, together with
  `unknown_positions` (records sent in the request in flight, which may or may not have been written) and
  `not_attempted_positions`, all as positions in your data; the task log lists both sets of positions too. An error stops the task with `DreamhubBulkError`;
  if Airflow stops the task (a timeout or a kill), its own exception is kept and the same report is written.
- A refused API token (HTTP 401), or a rate limit that outlasts the retries (HTTP 429), stops a `delete` at
  that record; the rest are reported as not attempted. If an earlier attempt of that delete may already have
  been applied (its connection dropped or a gateway answered), the record is reported as unknown, not failed. A gateway error (502, 503, 504) is
  retried, since deleting a record twice is harmless; if it persists, the run stops with that record reported
  as unknown. Other errors fail just that record.
- Records written before a task fails stay written. Running a `create` again creates them again, so for loads
  that may be retried, use `upsert` with `match_field`: a second run updates the records the first run made
  with the values it sends. An `upsert` without `match_field` would only fill their empty fields.
- The task returns at most 100 failures and 1,000 ids; set `results_path` to keep the complete result.
- `delete` is a soft delete, one request per record; `batch_size` and `override` do not apply to it.
- When every record of a batch fails, Dreamhub reports one reason for the whole batch.
- A batch that fails Dreamhub's input checks (for example a required field is missing) is not written at all:
  each invalid record fails with the field and the reason, and the others of that batch fail with
  `not written: another record in the same batch is invalid`.

## Other endpoints

```python
from dreamhub_airflow.operators.api import DreamhubApiOperator

DreamhubApiOperator(task_id="stages", endpoint="deals/stages", query_params={"limit": 50})
```

`endpoint`, `data` and `query_params` are templated. The JSON response is the task's return value, so it goes
to XCom: use this for small responses. Reads are retried on gateway errors; writes are not, unless you set
`retry_writes=True` for an endpoint that is safe to repeat.

## Using the hook directly

```python
from dreamhub_airflow.hooks.dreamhub import DreamhubHook

hook = DreamhubHook()
try:
    for company in hook.iter_records("companies", {"status": 1}):
        ...
    # Today's bulk update needs every field a new company requires (see Limitations).
    result = hook.bulk("companies", "update", [{"id": "...", "name": "Acme", "status": 1, "seats": 10}])
finally:
    hook.close()
```

## Example DAGs

See [`example_dags/`](example_dags):

- `dreamhub_to_warehouse.py`: extract contracts and revenue items to object storage, then load them into a
  warehouse table.
- `usage_to_dreamhub.py`: read a usage file and update companies matched on a key field.

## Limitations

- Each extract reads the full result of its filter (no incremental "changed since" read yet).
- A bulk request carries at most 500 records; larger inputs are split automatically.
- `update` and `upsert` currently need every field that creating the record requires (for companies, `name`
  and `status`), even for records matched with `match_field`: Dreamhub checks each record of a bulk update as
  a full record. A record sending only the fields to change fails with `<field>: Field required` and nothing is
  written. This also applies to `example_dags/usage_to_dreamhub.py`. Partial updates will work once Dreamhub
  accepts them in bulk; no provider change is needed then.

## Troubleshooting

- **Every request returns HTTP 401.** The API key has expired or was revoked, or the Dreamhub user it belongs
  to was deactivated. Check the key on **Settings → API Keys** and replace it in the Airflow connection.
- **The log shows only `failed with HTTP <status>`.** The task log never carries Dreamhub's own error text,
  because it can quote your data. The text is on the raised `DreamhubApiError` as `detail`, and for bulk loads
  each record's reason is in the task's return value and in `results_path`.
- **The integration user was deactivated without anyone doing it.** If your Dreamhub account provisions users
  from your identity provider (SCIM), a user that does not exist there is deactivated when the two are
  reconciled. Ask your Dreamhub admin to exclude the integration user's email from SCIM deprovisioning, or
  create the user in your identity provider.
- **`DreamhubConsistencyError`.** Records were added or removed while the extract was reading. Run the task
  again (see *Completeness* above).
- **`DreamhubApiError` with HTTP 429 after several retries.** The rate limit lasted longer than the retry budget.
  Raise `max_retries` or `max_retry_wait` in the connection extras, or run fewer tasks in parallel.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: see [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
