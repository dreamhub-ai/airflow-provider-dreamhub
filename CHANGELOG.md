# Changelog

## 0.2.0

- Activities can be read: `DreamhubExtractOperator(entity="activities", ...)` and
  `DreamhubHook.iter_records("activities", ...)` read every activity in the account that matches the filter,
  with the same paging and completeness check as the other entities. One record's activities are read with
  `DreamhubApiOperator` (e.g. `companies/<id>/activities/filter`) or the hook (`companies/<id>/activities`);
  these reads were refused until now. Writing activities is unchanged. `DreamhubHook.check_readable`, which
  implemented the refusal, is removed.
- README: `match_existing` describes how a record is matched. Companies are matched by the domain of their
  `website` first, and by name when the record has no usable `website` or no company has that domain; people
  by email; leads, deals and every other entity are always created. The README said companies were matched
  on "domain and name".

## 0.1.1

- `DreamhubBulkOperator`: an `upsert` with `match_field` now updates the records it matched with the values
  sent (a null still never clears a stored value unless `override=True`) and upserts only the records it did
  not match. In 0.1.0 matched records went through Dreamhub's upsert, which fills only empty fields, so a
  rerun with changed data left the stored values unchanged. The matched records are sent first, as a bulk
  update, so `succeeded_ids` lists them before the new records.
- README: `upsert` without `match_field` follows Dreamhub's upsert rule (fills empty fields only with
  `override=False`); the retry advice now says what a second run changes.

## 0.1.0

First release.

- `DreamhubHook`: API-token connection (type `dreamhub`), paged reads with duplicate removal and a completeness
  check, rate-limit handling (`Retry-After`), bulk create/update/upsert/delete with per-record results, id
  lookup by any field.
- `DreamhubExtractOperator`: NDJSON or CSV to a local path or object storage.
- `DreamhubBulkOperator`: bulk writes from a list or a file, with optional matching on a field you name.
- `DreamhubApiOperator`: any other endpoint (`endpoint`, `data`, `query_params`).
- Example DAGs for a warehouse extract and a usage update.
