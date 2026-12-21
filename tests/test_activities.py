"""Activities are read like the other entities: account-wide by filter, or one record's timeline."""

from __future__ import annotations

import json

import httpx
import pytest
import respx

from dreamhub_airflow.hooks.dreamhub import DreamhubConsistencyError, DreamhubHook
from dreamhub_airflow.operators.api import DreamhubApiOperator
from dreamhub_airflow.operators.extract import DreamhubExtractOperator
from dreamhub_airflow.records import JsonValue, Record
from tests.helpers import BASE_URL

# Every activity in the account, filtered like any entity's `/filter`.
ACCOUNT_ACTIVITIES = f"{BASE_URL}/users/activities/filter"


def _activity(activity_id: str, **fields: JsonValue) -> Record:
    """One activity row as the API returns it: its id plus whatever fields the test needs."""
    return {"id": activity_id, **fields}


def _new_activity(**fields: JsonValue) -> Record:
    """An activity to create: no id yet."""
    return dict(fields)


def _page(rows: list[Record], total: int, page: int = 1, size: int = 100) -> httpx.Response:
    pages = max(1, -(-total // size))
    return httpx.Response(200, json={"activities": rows, "total": total, "page": page, "size": size, "pages": pages})


def _bulk_result(succeeded_ids: list[str]) -> httpx.Response:
    return httpx.Response(200, json={"successfulIds": succeeded_ids, "errors": {}})


class TestAccountActivities:
    @respx.mock
    def test_reads_the_account_wide_filter_sorted_by_id(self, hook: DreamhubHook) -> None:
        route = respx.post(ACCOUNT_ACTIVITIES).mock(return_value=_page([_activity("a-1"), _activity("a-2")], total=2))

        rows = hook.get_records("activities", {"type": [1, 2]})

        assert [row["id"] for row in rows] == ["a-1", "a-2"]
        request = route.calls[0].request
        assert json.loads(request.content) == {"filters": {"type": [1, 2]}, "sort": {"field": "id", "ascending": True}}

    @respx.mock
    def test_reads_every_page(self, hook: DreamhubHook) -> None:
        route = respx.post(ACCOUNT_ACTIVITIES).mock(
            side_effect=[
                _page([_activity("a-1"), _activity("a-2")], total=3, page=1, size=2),
                _page([_activity("a-3")], total=3, page=2, size=2),
            ]
        )

        rows = hook.get_records("activities", page_size=2)

        assert [row["id"] for row in rows] == ["a-1", "a-2", "a-3"]
        assert [call.request.url.params["page"] for call in route.calls] == ["1", "2"]

    @respx.mock
    def test_nothing_matching_is_an_empty_read(self, hook: DreamhubHook) -> None:
        respx.post(ACCOUNT_ACTIVITIES).mock(return_value=httpx.Response(404, json={"detail": "No activities found"}))

        assert hook.get_records("activities", {"type": [99]}) == []

    @respx.mock
    def test_a_read_that_comes_back_short_fails_like_any_entity(self, hook: DreamhubHook) -> None:
        respx.post(ACCOUNT_ACTIVITIES).mock(return_value=_page([_activity("a-1")], total=2, size=2))

        with pytest.raises(DreamhubConsistencyError, match="activities"):
            hook.get_records("activities", page_size=2)

    @respx.mock
    def test_the_extract_writes_activities_to_a_file(self, tmp_path) -> None:
        respx.post(ACCOUNT_ACTIVITIES).mock(return_value=_page([_activity("a-1", type=9)], total=1))
        target = tmp_path / "activities.ndjson"

        result = DreamhubExtractOperator(task_id="extract", entity="activities", output_path=str(target)).execute({})

        assert result == {"path": str(target), "count": 1}
        assert target.read_text(encoding="utf-8") == '{"id": "a-1", "type": 9}\n'


class TestOneRecordsActivities:
    @respx.mock
    def test_reads_one_records_timeline_through_the_hook(self, hook: DreamhubHook) -> None:
        route = respx.post(f"{BASE_URL}/companies/c-1/activities/filter").mock(
            return_value=_page([_activity("a-1")], total=1)
        )

        assert hook.get_records("companies/c-1/activities") == [_activity("a-1")]
        assert route.call_count == 1

    @respx.mock
    def test_the_generic_operator_reads_one_records_timeline(self) -> None:
        route = respx.post(f"{BASE_URL}/companies/c-1/activities/filter").mock(
            return_value=_page([_activity("a-1")], total=1)
        )

        result = DreamhubApiOperator(task_id="call", endpoint="companies/c-1/activities/filter", method="post").execute(
            {}
        )

        assert isinstance(result, dict)
        assert result["activities"] == [_activity("a-1")]
        assert route.call_count == 1


class TestActivityWrites:
    @respx.mock
    def test_a_bulk_write_of_activities_keeps_the_activities_path(self, hook: DreamhubHook) -> None:
        """Only reads move to the account-wide path; writes go where they always went."""
        route = respx.post(f"{BASE_URL}/activities/bulk/create").mock(return_value=_bulk_result(["a-1"]))

        result = hook.bulk("activities", "create", [_new_activity(type=9)])

        assert route.call_count == 1
        assert result.succeeded_ids == ["a-1"]

    @respx.mock
    def test_matching_activities_by_a_field_reads_the_account_wide_filter(self, hook: DreamhubHook) -> None:
        """A `match_field` lookup is a read, so it takes the read path; the write that follows does not."""
        route = respx.post(ACCOUNT_ACTIVITIES).mock(return_value=_page([_activity("a-1", externalId="x-1")], total=1))

        found = hook.resolve_ids("activities", "externalId", ["x-1", "x-2"])

        assert found == {"x-1": ["a-1"], "x-2": []}
        assert route.call_count == 1
        request = route.calls[0].request
        assert request.url.params["include_additionals"] == "true"
        assert json.loads(request.content)["filters"] == {"externalId": ["x-1", "x-2"]}
