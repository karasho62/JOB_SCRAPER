"""Coverage is deterministic across the order of workers and manual pauses."""

from itertools import permutations

import pytest

from app.workflows.linkedin_listing_progress import LinkedInListingProgress
from app.workflows.listing_checkpoint import ListingCheckpoint


OPTIONS = {"max_consecutive_stalled_pages": 3, "duplicate_ratio_threshold": 0.95}


def _targets():
    return [
        {"classification_id": "linkedin:it", "normalized_keyword": key}
        for key in (None, "python", "data", "python")
    ]


@pytest.mark.parametrize("order", list(permutations(range(4))))
def test_credit_uses_plan_order_even_when_a_later_query_finishes_first(order):
    pages = [["a", "b"], ["c", "a", "d"], ["c", "e", "e"], ["f", "e", "b"]]
    progress = LinkedInListingProgress(_targets())
    for i in order:
        progress.tracker(i, **OPTIONS)
        progress.settle(i, pages[i])
        progress.close(i, completed=True)
    by_term = {entry.normalized_keyword: entry for entry in progress.updates()}
    assert by_term["python"].newly_contributed_job_ids == 3
    assert by_term["python"].duplicate_rate == 0.5
    assert by_term["data"].newly_contributed_job_ids == 1
    assert by_term["data"].duplicate_rate == pytest.approx(2 / 3)
    assert all(entry.run_at for entry in by_term.values())


def test_repeated_pause_keeps_settled_keyword_times_and_excludes_an_incomplete_term():
    cursor = ListingCheckpoint()
    progress = LinkedInListingProgress(_targets())
    for index in range(3):
        cursor.claim(index)
        progress.tracker(index, **OPTIONS)
        progress.settle(index, ["1", str(index + 2)])
        cursor.complete_page(index, 1, 2, finished=index != 1)
        if index != 1:
            progress.close(index, completed=True)
    previous = progress.updates()
    assert [result.normalized_keyword for result in previous] == ["data"]
    for page in (2, 3, 4):
        saved = progress.save(None, None, cursor)
        progress = LinkedInListingProgress(_targets())
        progress.restore(None, None, cursor, saved, **OPTIONS)
        assert progress.updates() == previous
        decision = progress.settle(1, ["1", "3"])
        assert decision.is_stalled == (page == 4)
        cursor.complete_page(1, page, 2, finished=decision.is_stalled)
    progress.close(1, completed=True)
    progress.tracker(3, **OPTIONS)
    progress.close(3, completed=False)
    assert progress.updates() == previous


def test_missing_previous_coverage_cannot_overwrite_complete_keyword_stats():
    cursor = ListingCheckpoint(next_target=3, active={2: 3}, pages_completed=4, cards_seen=80)
    progress = LinkedInListingProgress(_targets())
    progress.restore(None, None, cursor, cursor.snapshot(), **OPTIONS)
    progress.tracker(2, **OPTIONS)
    progress.settle(2, ["new"])
    progress.close(2, completed=True)
    assert progress.updates() == []


def test_progress_for_a_different_cursor_is_rejected():
    progress = LinkedInListingProgress(_targets())
    cursor = ListingCheckpoint(next_target=1, active={0: 2}, pages_completed=1, cards_seen=1)
    progress.tracker(0, **OPTIONS)
    progress.settle(0, ["old"])
    saved = progress.save(None, None, cursor)
    cursor.complete_page(0, 2, 1, finished=False)
    with pytest.raises(ValueError, match="checkpoint"):
        progress.restore(None, None, cursor, saved, **OPTIONS)


@pytest.mark.parametrize(
    "patch",
    [
        {"keyword_coverage": 1}, {"keyword_coverage": False}, {"totals": {"0": 1}},
        {"totals": {"0": 1, "1": 1}}, {"totals": {"0": 2, "2": 0}},
        {"totals": {"0": -1, "1": 3}}, {"totals": {"0": 2.0}}, {"totals": {"00": 2}},
        {"first_target": {"one": True}}, {"first_target": {"one": 0, "two": 1}},
        {"first_target": {"one": 0, "two": 0, "three": 0}},
        {"finished": {"1": "2026-12-17T01:00:00Z"}}, {"finished": {"8": "2026-12-17T01:00:00Z"}},
        {"trackers": {}}, {"trackers": {"0": {"stalls": 2, "ids": ["one", "two"]}}},
        {"trackers": {"0": {"stalls": 0, "ids": ["one", "one"]}}},
        {"trackers": {"0": {"stalls": 0, "ids": ["one", "three"]}}},
        {"trackers": {"0": {"stalls": 0, "ids": ["one", "two"]}, "1": {"stalls": 0, "ids": ["one"]}}},
        {"trackers": {"0": {"ids": ["one", "two"]}}},
    ],
)
def test_corrupt_keyword_snapshot_is_rejected_before_restoring_any_state(patch):
    progress = LinkedInListingProgress(_targets())
    cursor = ListingCheckpoint(next_target=2, active={0: 2, 1: 1}, pages_completed=1, cards_seen=2)
    progress.tracker(0, **OPTIONS)
    progress.settle(0, ["one", "two"])
    progress.tracker(1, **OPTIONS)
    saved = progress.save(None, None, cursor)
    saved["linkedin_progress"].update(patch)

    restored = LinkedInListingProgress(_targets())
    with pytest.raises(ValueError):
        restored.restore(None, None, cursor, saved, **OPTIONS)
    assert not restored.trackers and not restored.first_target and not restored.totals
    assert not restored.finished and restored.keywords == progress.keywords


def test_a_saved_snapshot_does_not_share_later_page_mutations():
    progress = LinkedInListingProgress(_targets())
    cursor = ListingCheckpoint(next_target=1, active={0: 2}, pages_completed=1, cards_seen=1)
    progress.tracker(0, **OPTIONS)
    progress.settle(0, ["one"])
    saved = progress.save(None, None, cursor)
    progress.settle(0, ["two"])
    restored = LinkedInListingProgress(_targets())
    restored.restore(None, None, cursor, saved, **OPTIONS)
    assert restored.first_target == {"one": 0}
    assert restored.trackers[0].seen_job_ids == {"one"}
