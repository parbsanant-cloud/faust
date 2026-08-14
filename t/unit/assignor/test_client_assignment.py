import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    def test_constructor_defaults(self):
        assignment = CopartitionedAssignment()
        assert assignment.actives == set()
        assert assignment.standbys == set()
        assert assignment.topics == set()

    def test_validate__removes_standbys_that_are_actives(self):
        assignment = CopartitionedAssignment(
            actives={1, 2}, standbys={2, 3}, topics={'foo'})
        assignment.validate()
        assert assignment.actives == {1, 2}
        assert assignment.standbys == {3}

    def test_validate__disjoint_is_untouched(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})
        assignment.validate()
        assert assignment.actives == {1}
        assert assignment.standbys == {2}

    def test_get_assigned_partitions(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})
        assert assignment.get_assigned_partitions(active=True) is (
            assignment.actives)
        assert assignment.get_assigned_partitions(active=False) is (
            assignment.standbys)

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(actives={0, 1}, standbys={2})
        assert assignment.num_assigned(active=True) == 2
        assert assignment.num_assigned(active=False) == 1

    def test_get_unassigned(self):
        assignment = CopartitionedAssignment(actives={0, 2}, standbys={1})
        assert assignment.get_unassigned(4, active=True) == {1, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 2, 3}

    def test_get_unassigned__partition_out_of_range(self):
        assignment = CopartitionedAssignment(actives={0, 9})
        with pytest.raises(AssertionError):
            assignment.get_unassigned(4, active=True)

    def test_assign_unassign_partition(self):
        assignment = CopartitionedAssignment()
        assignment.assign_partition(3, active=True)
        assignment.assign_partition(4, active=False)
        assert assignment.actives == {3}
        assert assignment.standbys == {4}
        assignment.unassign_partition(3, active=True)
        assignment.unassign_partition(4, active=False)
        assert not assignment.actives
        assert not assignment.standbys

    def test_unassign_partition__not_assigned(self):
        assignment = CopartitionedAssignment()
        with pytest.raises(KeyError):
            assignment.unassign_partition(3, active=True)

    def test_pop_partition(self):
        assignment = CopartitionedAssignment(actives={7}, standbys={8})
        assert assignment.pop_partition(active=True) == 7
        assert not assignment.actives
        assert assignment.pop_partition(active=False) == 8
        assert not assignment.standbys

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3}, standbys={4, 5, 6, 7})
        assignment.unassign_extras(capacity=2, replicas=1)
        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2
        assert assignment.actives.issubset({0, 1, 2, 3})
        assert assignment.standbys.issubset({4, 5, 6, 7})

    def test_unassign_extras__no_replicas_drops_all_standbys(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})
        assignment.unassign_extras(capacity=4, replicas=0)
        assert assignment.actives == {0}
        assert not assignment.standbys

    def test_unassign_extras__within_capacity(self):
        assignment = CopartitionedAssignment(actives={0, 1}, standbys={2})
        assignment.unassign_extras(capacity=2, replicas=1)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_partition_assigned(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert assignment.partition_assigned(0, active=True)
        assert not assignment.partition_assigned(1, active=True)
        assert assignment.partition_assigned(1, active=False)
        assert not assignment.partition_assigned(0, active=False)

    def test_promote_standby_to_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assignment.promote_standby_to_active(1)
        assert assignment.actives == {0, 1}
        assert not assignment.standbys

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(2)

    def test_can_assign__active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(1, active=True)
        assert assignment.can_assign(2, active=True)

    def test_can_assign__standby_not_when_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_repr(self):
        assert repr(CopartitionedAssignment(actives={1}))


class test_ClientAssignment:

    @pytest.fixture()
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 2], 'bar': [0]},
            standbys={'foo': [1], 'bar': [1]},
        )

    def test_active_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 2), TP('bar', 0),
        }

    def test_standby_tps(self, *, assignment):
        assert assignment.standby_tps == {TP('foo', 1), TP('bar', 1)}

    def test_kafka_protocol_assignment(self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'bar'}
        assert sorted(
            assignment.kafka_protocol_assignment(table_manager)) == [
                ('bar', [0, 1]),
                ('foo', [0, 2]),
        ]
        # standbys are not merged into the assignment itself.
        assert assignment.actives == {'foo': [0, 2], 'bar': [0]}

    def test_kafka_protocol_assignment__changelog_without_active(self):
        assignment = ClientAssignment(
            actives={'foo': [0]},
            standbys={'changelog': [1, 2]},
        )
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'changelog'}
        assert sorted(
            assignment.kafka_protocol_assignment(table_manager)) == [
                ('changelog', [1, 2]),
                ('foo', [0]),
        ]

    def test_kafka_protocol_assignment__no_changelogs(self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = set()
        assert sorted(
            assignment.kafka_protocol_assignment(table_manager)) == [
                ('bar', [0]),
                ('foo', [0, 2]),
        ]

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0, 1}, standbys={2}, topics={'foo', 'bar'}))
        assert set(assignment.actives['foo']) == {0, 1}
        assert set(assignment.actives['bar']) == {0, 1}
        assert set(assignment.standbys['foo']) == {2}
        assert set(assignment.standbys['bar']) == {2}

    def test_add_copartitioned_assignment__already_assigned(self):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, topics={'foo'}))

    def test_add_copartitioned_assignment__already_standby(self):
        assignment = ClientAssignment(actives={}, standbys={'foo': [0]})
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, topics={'foo'}))

    def test_copartitioned_assignment(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copartitioned.topics == {'foo', 'bar'}
        # the first topic with a non-empty assignment decides the partitions.
        assert copartitioned.actives in ({0, 2}, {0})
        assert copartitioned.actives.isdisjoint(copartitioned.standbys)

    def test_copartitioned_assignment__skips_empty_assignments(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]},
            standbys={'foo': [], 'bar': [4]},
        )
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copartitioned.actives == {3}
        assert copartitioned.standbys == {4}

    def test_copartitioned_assignment__unassigned_topics(self):
        assignment = ClientAssignment(actives={}, standbys={})
        copartitioned = assignment.copartitioned_assignment({'foo'})
        assert not copartitioned.actives
        assert not copartitioned.standbys
        assert copartitioned.topics == {'foo'}

    def test_copartitioned_assignment__validates(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [1, 2]})
        copartitioned = assignment.copartitioned_assignment({'foo'})
        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_roundtrip(self, *, assignment):
        restored = ClientAssignment.loads(assignment.dumps())
        assert restored.actives == assignment.actives
        assert restored.standbys == assignment.standbys


class test_ClientMetadata:

    def test_topic_groups_default(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://foo:8000',
            changelog_distribution={},
        )
        assert metadata.topic_groups == {}

    def test_roundtrip(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(
                actives={'foo': [0]}, standbys={'foo': [1]}),
            url='http://foo:8000',
            changelog_distribution={'http://foo:8000': {'foo': [0]}},
            topic_groups={'foo': 0},
        )
        restored = ClientMetadata.loads(metadata.dumps())
        assert restored.url == metadata.url
        assert restored.assignment.actives == {'foo': [0]}
        assert restored.assignment.standbys == {'foo': [1]}
        assert restored.changelog_distribution == (
            metadata.changelog_distribution)
        assert restored.topic_groups == {'foo': 0}
