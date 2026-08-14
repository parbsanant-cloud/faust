from collections import deque
from functools import partial
import pytest
from faust.utils.functional import (
    consecutive_numbers,
    deque_prune,
    deque_pushpopmax,
    translate,
)


@pytest.mark.parametrize('numbers,expected', [
    ([1, 2, 3, 4, 6, 7, 8], [1, 2, 3, 4]),
    ([1, 4, 6, 8, 10], [1]),
    ([1], [1]),
    ([103, 104, 105, 106, 100000000000], [103, 104, 105, 106]),
])
def test_consecutive_numbers(numbers, expected):
    assert next(consecutive_numbers(numbers), None) == expected


def test_deque_pushpop_max():
    d = deque([])
    deque_pushpopmax(d, 1, max=None)
    assert d == deque([1])
    deque_pushpopmax(d, 2, max=3)
    assert d == deque([1, 2])
    deque_pushpopmax(d, 3, max=3)
    assert d == deque([1, 2, 3])
    deque_pushpopmax(d, 4, max=3)
    assert d == deque([2, 3, 4])
    for i in range(5, 100):
        deque_pushpopmax(d, i, max=3)
        assert d == deque([i - 2, i - 1, i])


def test_consecutive_numbers__all_runs():
    assert list(consecutive_numbers([1, 2, 4, 5, 6, 9])) == [
        [1, 2], [4, 5, 6], [9],
    ]


def test_consecutive_numbers__empty():
    assert list(consecutive_numbers([])) == []


def test_deque_prune__no_max():
    d = deque([1, 2, 3])
    assert deque_prune(d) is None
    assert d == deque([1, 2, 3])


def test_deque_prune__under_max():
    d = deque([1, 2, 3])
    assert deque_prune(d, max=3) is None
    assert d == deque([1, 2, 3])


def test_deque_prune__over_max():
    d = deque([1, 2, 3, 4])
    assert deque_prune(d, max=2) == 1
    assert d == deque([2, 3, 4])


def test_deque_pushpopmax__returns_evicted():
    d = deque([1, 2])
    assert deque_pushpopmax(d, 3, max=2) == 1
    assert d == deque([2, 3])


@pytest.mark.parametrize('table,s,expected', [
    ({'.': '_', '@': '.'}, 'foo.bar@baz', 'foo_bar.baz'),
    ({}, 'foo', 'foo'),
    ({'foo': 'bar'}, 'foofoo', 'barbar'),
    ({'ab': 'b', 'b': 'c'}, 'ab', 'c'),
    ({'x': 'y'}, '', ''),
])
def test_translate(table, s, expected):
    assert translate(table, s) == expected


def test_translate__partial():
    t = partial(translate, {'.': '_'})
    assert t('foo.bar') == 'foo_bar'
