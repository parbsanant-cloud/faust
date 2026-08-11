from typing import Set

import pytest
from mode.utils.mocks import Mock

from faust.assignor.client_assignment import (
    ClientAssignment,
    CopartitionedAssignment,
)
from faust.types import TP
from faust.types.tables import TableManagerT


def table_manager(changelog_topics: Set[str]) -> TableManagerT:
    return Mock(
        name='table_manager',
        autospec=TableManagerT,
        changelog_topics=changelog_topics,
    )


class test_ClientAssignment:

    @pytest.fixture()
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0]},
            standbys={'foo': [2], 'foo-changelog': [0, 1], 'bar': [1]},
        )

    def test_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0)}
        assert assignment.standby_tps == {
            TP('foo', 2), TP('foo-changelog', 0),
            TP('foo-changelog', 1), TP('bar', 1),
        }

    def test_kafka_protocol_assignment(self, *, assignment):
        protocol_assignment = dict(assignment.kafka_protocol_assignment(
            table_manager({'foo-changelog'})))

        assert protocol_assignment == {
            'foo': [0, 1],
            'bar': [0],
            'foo-changelog': [0, 1],
        }
        # the original assignment is not modified
        assert assignment.actives == {'foo': [0, 1], 'bar': [0]}

    def test_kafka_protocol_assignment__extends_actives(self):
        assignment = ClientAssignment(
            actives={'foo-changelog': [0]},
            standbys={'foo-changelog': [1]},
        )

        protocol_assignment = dict(assignment.kafka_protocol_assignment(
            table_manager({'foo-changelog'})))

        assert protocol_assignment == {'foo-changelog': [0, 1]}
        assert assignment.actives == {'foo-changelog': [0]}

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})

        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0, 1},
            standbys={2},
            topics={'foo', 'bar'},
        ))

        assert sorted(assignment.actives) == ['bar', 'foo']
        assert sorted(assignment.standbys) == ['bar', 'foo']
        for topic in ('foo', 'bar'):
            assert sorted(assignment.actives[topic]) == [0, 1]
            assert sorted(assignment.standbys[topic]) == [2]

    def test_add_copartitioned_assignment__duplicate_topic(self):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})

        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, standbys=set(), topics={'foo', 'bar'}))

    def test_add_copartitioned_assignment__duplicate_standby_topic(self):
        assignment = ClientAssignment(actives={}, standbys={'bar': [0]})

        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, standbys=set(), topics={'bar'}))

    def test_copartitioned_assignment(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        assert copartitioned.topics == {'foo', 'bar'}
        # takes the first valid partition set found for the topics
        assert copartitioned.actives in ({0, 1}, {0})
        assert copartitioned.standbys in ({2}, {1})
        # validate() removed any overlap
        assert copartitioned.actives.isdisjoint(copartitioned.standbys)

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'xuz'})

        assert copartitioned.actives == set()
        assert copartitioned.standbys == set()
        assert copartitioned.topics == {'xuz'}

    def test_colocated_partitions__skips_empty(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3, 4]}, standbys={})

        assert assignment._colocated_partitions(
            {'foo', 'bar'}, active=True) == {3, 4}
        assert assignment._colocated_partitions(
            {'foo', 'bar'}, active=False) == set()


class test_CopartitionedAssignment:

    def test_validate(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={1, 2}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_validate__no_overlap(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {0}
        assert assignment.standbys == {1}

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={2}, topics={'foo'})

        assert assignment.num_assigned(active=True) == 2
        assert assignment.num_assigned(active=False) == 1

    def test_get_unassigned(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={2}, topics={'foo'})

        assert assignment.get_unassigned(4, active=True) == {2, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 1, 3}

    def test_promote_standby_to_active(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1, 2}, topics={'foo'})

        assignment.promote_standby_to_active(1)

        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo'})

        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(2)

    def test_can_assign(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo'})

        # cannot assign a partition already active
        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(2, active=True)
        # a standby cannot duplicate an active
        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2}, standbys={3, 4, 5}, topics={'foo'})

        assignment.unassign_extras(capacity=2, replicas=1)

        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2

    def test_unassign_extras__no_standbys(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={2, 3}, topics={'foo'})

        assignment.unassign_extras(capacity=1, replicas=0)

        assert len(assignment.actives) == 1
        assert assignment.standbys == set()

    def test_unassign_extras__within_capacity(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo'})

        assignment.unassign_extras(capacity=2, replicas=2)

        assert assignment.actives == {0}
        assert assignment.standbys == {1}

    def test_assign_unassign_partition(self):
        assignment = CopartitionedAssignment(topics={'foo'})

        assignment.assign_partition(0, active=True)
        assignment.assign_partition(1, active=False)

        assert assignment.partition_assigned(0, active=True)
        assert assignment.partition_assigned(1, active=False)
        assert not assignment.partition_assigned(1, active=True)

        assignment.unassign_partition(0, active=True)
        assert not assignment.partition_assigned(0, active=True)
        assert assignment.pop_partition(active=False) == 1
        assert assignment.standbys == set()

    def test_repr(self):
        assert repr(CopartitionedAssignment(topics={'foo'}))
