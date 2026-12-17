"""Resume progress cannot expand page budgets or discard unfinished targets."""

import pytest

from app.workflows.listing_checkpoint import ListingCheckpoint


def restore(saved):
    return ListingCheckpoint.restore(
        {"listing_checkpoint": saved}, targets=4, depth=3, concurrency=2,
    )


@pytest.mark.parametrize(
    "patch",
    [
        {"next_target": True}, {"pages_completed": 0.9}, {"cards_seen": 2**64},
        {"active": {"0": 1, "00": 2}}, {"active": {"1": 1, 1: 2}},
        {"active": {"2": 1}}, {"active": {"0": True}}, {"active": {"0": 4}},
        {"active": []}, {"active": None}, {"pages_skipped": -1},
        {"pages_completed": 3}, {"pages_skipped": 1},
    ],
)
def test_checkpoint_refuses_invalid_or_ambiguous_positions(patch):
    with pytest.raises(ValueError, match="checkpoint"):
        restore({
            "next_target": 2, "active": {"0": 2, "1": 1}, "pages_completed": 1,
            "cards_seen": 10, **patch,
        })


def test_replay_keeps_pending_work_and_terminal_page_costs_across_repeated_pauses():
    checkpoint = ListingCheckpoint()
    checkpoint.claim(0)
    checkpoint.claim(1)
    checkpoint.complete_page(1, 1, 12, finished=False)
    checkpoint.skip_target(1)
    assert checkpoint.claim(2) == 1
    snapshot = checkpoint.snapshot()
    assert snapshot["active"] == {"0": 1, "2": 1}
    restored = restore(snapshot)
    remaining = restored.remaining(4)
    assert restored.requests_settled == 2
    assert restored.pages_completed == 1
    assert restored.claim(next(remaining)) == 1
    restored.complete_page(0, 1, 4, finished=True)
    assert list(remaining) == [2, 3]
    assert list(restore(restored.snapshot()).remaining(4)) == [2, 3]
    assert restored.requests_settled == 3
    assert restored.cards_seen == 16


def test_old_checkpoints_keep_their_original_page_counts():
    checkpoint = restore({
        "next_target": 2, "active": {"1": 2}, "pages_completed": 2, "cards_seen": 4,
    })
    assert checkpoint.requests_settled == 2
    assert list(checkpoint.remaining(4)) == [1, 2, 3]
