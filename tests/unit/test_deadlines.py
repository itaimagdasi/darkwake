"""Slice 2.4: the deadline heap with lazy deletion."""

from hypothesis import given
from hypothesis import strategies as st

from darkwake.tracking.deadlines import DeadlineHeap


def test_fires_once_when_due_and_not_before() -> None:
    h = DeadlineHeap()
    h.schedule(1, 100)
    assert h.pop_due(99) == []
    assert h.pop_due(100) == [(100, 1)]  # inclusive: "passed" means W >= deadline
    assert h.pop_due(10_000) == []  # fired already
    assert len(h) == 0


def test_rescheduling_invalidates_the_old_deadline_without_touching_the_heap() -> None:
    h = DeadlineHeap()
    h.schedule(1, 100)
    h.schedule(1, 160)
    assert (len(h), h.entries, h.stale) == (1, 2, 1)  # nothing removed, just outdated
    assert h.pop_due(130) == []  # the stale 100 is discarded, not fired
    assert h.entries == 1
    assert h.pop_due(170) == [(160, 1)]


def test_cancel_drops_the_deadline() -> None:
    h = DeadlineHeap()
    h.schedule(1, 100)
    h.cancel(1)
    h.cancel(1)  # idempotent
    assert h.deadline_of(1) is None
    assert h.pop_due(1_000) == []


def test_rescheduling_to_an_earlier_time_works() -> None:
    h = DeadlineHeap()
    h.schedule(1, 500)
    h.schedule(1, 100)
    assert h.pop_due(100) == [(100, 1)]
    assert h.pop_due(1_000) == []  # the stale 500 must not fire a second time


def test_equal_deadlines_fire_in_key_order() -> None:
    h = DeadlineHeap()
    for key in (30, 10, 20):
        h.schedule(key, 100)
    assert h.pop_due(100) == [(100, 10), (100, 20), (100, 30)]


def test_compaction_bounds_the_heap_and_changes_nothing_observable() -> None:
    h = DeadlineHeap()
    for round_ in range(200):  # 10 keys rescheduled 200 times each: 2,000 schedules
        for key in range(10):
            h.schedule(key, 1_000 + round_ * 10 + key)
    assert len(h) == 10
    assert h.entries <= 1024 + 1  # not 2,000: stale entries were swept
    assert h.pop_due(10**9) == [(1_000 + 199 * 10 + k, k) for k in range(10)]


@given(
    st.lists(
        st.one_of(
            st.tuples(st.just("schedule"), st.integers(0, 5), st.integers(0, 50)),
            st.tuples(st.just("cancel"), st.integers(0, 5), st.just(0)),
            st.tuples(st.just("pop"), st.just(0), st.integers(0, 60)),
        ),
        max_size=60,
    )
)
def test_matches_a_plain_dict_model(ops: list[tuple[str, int, int]]) -> None:
    heap = DeadlineHeap()
    model: dict[int, int] = {}
    for op, key, value in ops:
        if op == "schedule":
            heap.schedule(key, value)
            model[key] = value
        elif op == "cancel":
            heap.cancel(key)
            model.pop(key, None)
        else:
            expected = sorted((d, k) for k, d in model.items() if d <= value)
            for _, k in expected:
                del model[k]
            assert heap.pop_due(value) == expected
        assert len(heap) == len(model)
        assert all(heap.deadline_of(k) == d for k, d in model.items())
