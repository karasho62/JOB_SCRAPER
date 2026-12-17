"""OfferToday listing identity changes across pages, conditions and workers."""

import pytest

from app.sources.offertoday.detail_identity import OfferTodayDetailIdentity
from app.sources.offertoday.listing.models import ListingConditionCheckpoint, ListingRunState
from app.sources.offertoday.listing.row_analysis import reconcile_page_rows


def _row(job, route):
    return {"raw_data": {"jobId": job, "encryptJobId": route}}


def _page(state, rows, supplemental=()):
    return reconcile_page_rows(
        run_state=state, parsed_rows=rows, parsed_supplemental_rows=list(supplemental),
        raw_supplemental_row_count=len(supplemental), condition_seen_result_job_ids=set(),
    )


def _accept(state, page):
    assert not page.page_issues and not page.page_conflicts
    state.apply_identities(page.identity_updates)
    state.accepted_job_ids.update(page.accepted_updates)
    state.staged_identity_values.update(page.stage_identity_values)


@pytest.mark.parametrize("reverse", [False, True])
def test_explicit_upgrade_frees_old_fallback_route_on_same_page(reverse):
    state = ListingRunState()
    _accept(state, _page(state, [_row("A", None)]))
    rows = [_row("A", "RA"), _row("B", "A")]
    page = _page(state, rows[::-1] if reverse else rows)
    assert page.candidate_accepted_job_count == 2
    _accept(state, page)
    assert state.job_by_route == {"RA": "A", "A": "B"}
    collision = _page(state, [_row("C", "A")])
    assert [(c.reason, c.job_ids) for c in collision.page_conflicts] == [
        ("one_encrypted_id_to_multiple_job_ids", ("B", "C")),
    ]
    assert not collision.stage_rows


def test_supplemental_collision_uses_old_and_current_routes_without_scanning_history():
    class NoScan(dict):
        def keys(self):
            raise AssertionError("a page must not rescan the entire listing run")

        items = values = __iter__ = keys

    state = ListingRunState(job_to_identity={
        str(i): OfferTodayDetailIdentity(str(i), f"route-{i}") for i in range(3000)
    })
    state.job_to_identity = NoScan(state.job_to_identity)
    page = _page(
        state, [_row("new", "current")],
        [_row("X", "route-2999"), _row("Y", "current"), _row("Z", "unrelated")],
    )
    assert page.supplemental_evidence_job_ids == ("Z",)
    assert [c.job_ids for c in page.supplemental_page_conflicts] == [("X",), ("Y",)]
    _accept(state, page)
    collision = _page(state, [_row("other", "route-1")])
    assert collision.page_conflicts[0].job_ids == ("1", "other")


def test_cursor_rollback_restores_old_route_and_only_removes_new_staging_keys():
    state = ListingRunState()
    _accept(state, _page(state, [_row("A", None), _row("C", "RC")]))
    checkpoint = ListingConditionCheckpoint(state)
    for rows in ([_row("A", "RA"), _row("B", "A")], [_row("B", "A"), _row("D", "RD")]):
        page = _page(state, rows)
        checkpoint.remember(page.identity_updates)
        checkpoint.staged.extend(page.stage_identity_values)
        _accept(state, page)
    collision = _page(state, [_row("D", "other"), _row("E", "RC")])
    checkpoint.remember(collision.page_rejected_job_ids)
    state.accepted_job_ids.difference_update(collision.page_rejected_job_ids)
    checkpoint.rollback()
    assert state.ordered_job_ids == ["A", "C"]
    assert state.ordered_job_id_set == state.accepted_job_ids == {"A", "C"}
    assert state.job_by_route == {"A": "A", "RC": "C"}
    assert state.staged_identity_values == {("A", "A", "jobId_fallback"), ("C", "RC", "encryptJobId")}
    assert _page(state, [_row("X", "RA")]).stage_rows
    assert not _page(state, [_row("A", None)]).stage_rows
