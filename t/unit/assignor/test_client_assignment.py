import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    @pytest.fixture
    def assignment(self):
        return CopartitionedAssignment(
            actives={0, 1},
            standbys={2, 3},
            topics={'foo', 'bar'},
        )

    def test_empty_constructor(self):
        assignment = CopartitionedAssignment()
        assert assignment.actives == set()
        assert assignment.standbys == set()
        assert assignment.topics == set()

    def test_validate_removes_standbys_also_active(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={1, 2}, topics={'foo'})
        assignment.validate()
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_validate_keeps_disjoint_assignment(self, *, assignment):
        assignment.validate()
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}

    def test_num_assigned(self, *, assignment):
        assert assignment.num_assigned(active=True) == 2
        assert assignment.num_assigned(active=False) == 2
        assignment.assign_partition(9, active=True)
        assert assignment.num_assigned(active=True) == 3

    def test_get_unassigned(self, *, assignment):
        assert assignment.get_unassigned(4, active=True) == {2, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 1}
        assert assignment.get_unassigned(6, active=True) == {2, 3, 4, 5}

    def test_get_unassigned_out_of_range(self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.get_unassigned(2, active=False)

    def test_pop_partition(self, *, assignment):
        partition = assignment.pop_partition(active=True)
        assert partition in {0, 1}
        assert partition not in assignment.actives
        assert len(assignment.actives) == 1

    def test_unassign_partition(self, *, assignment):
        assignment.unassign_partition(0, active=True)
        assert assignment.actives == {1}
        assignment.unassign_partition(2, active=False)
        assert assignment.standbys == {3}

    def test_unassign_partition_not_assigned(self, *, assignment):
        with pytest.raises(KeyError):
            assignment.unassign_partition(303, active=True)

    def test_assign_partition(self, *, assignment):
        assignment.assign_partition(7, active=True)
        assignment.assign_partition(8, active=False)
        assert assignment.actives == {0, 1, 7}
        assert assignment.standbys == {2, 3, 8}

    def test_assign_partition_is_idempotent(self, *, assignment):
        assignment.assign_partition(0, active=True)
        assert assignment.actives == {0, 1}

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2}, standbys={3, 4, 5}, topics={'foo'})
        assignment.unassign_extras(capacity=2, replicas=1)
        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2
        assert assignment.actives.issubset({0, 1, 2})
        assert assignment.standbys.issubset({3, 4, 5})

    def test_unassign_extras_within_capacity(self, *, assignment):
        assignment.unassign_extras(capacity=2, replicas=1)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}

    def test_unassign_extras_no_replicas_drops_all_standbys(self, *,
                                                            assignment):
        assignment.unassign_extras(capacity=2, replicas=0)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == set()

    def test_partition_assigned(self, *, assignment):
        assert assignment.partition_assigned(0, active=True)
        assert not assignment.partition_assigned(2, active=True)
        assert assignment.partition_assigned(2, active=False)
        assert not assignment.partition_assigned(0, active=False)

    def test_promote_standby_to_active(self, *, assignment):
        assignment.promote_standby_to_active(2)
        assert assignment.standbys == {3}
        assert assignment.actives == {0, 1, 2}
        assert assignment.actives.isdisjoint(assignment.standbys)

    def test_promote_standby_to_active_not_standby(self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(0)

    def test_get_assigned_partitions(self, *, assignment):
        assert assignment.get_assigned_partitions(True) is assignment.actives
        assert assignment.get_assigned_partitions(False) is assignment.standbys

    def test_can_assign_active(self, *, assignment):
        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(2, active=True)
        assert assignment.can_assign(9, active=True)

    def test_can_assign_standby_not_when_active(self, *, assignment):
        # a client cannot be standby for a partition it is active for
        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(2, active=False)
        assert assignment.can_assign(9, active=False)

    def test_repr(self, *, assignment):
        assert repr(assignment)


class test_ClientAssignment:

    @pytest.fixture
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0]},
            standbys={'foo': [2], 'bar': [1]},
        )

    def test_active_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0),
        }

    def test_standby_tps(self, *, assignment):
        assert assignment.standby_tps == {TP('foo', 2), TP('bar', 1)}

    def test_roundtrip_dumps_loads(self, *, assignment):
        restored = ClientAssignment.loads(assignment.dumps())
        assert restored == assignment
        assert restored.actives == assignment.actives
        assert restored.standbys == assignment.standbys
        assert restored.active_tps == assignment.active_tps

    def test_eq(self, *, assignment):
        assert assignment == ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0]},
            standbys={'foo': [2], 'bar': [1]},
        )
        assert assignment != ClientAssignment(actives={}, standbys={})

    def test_kafka_protocol_assignment(self, *, assignment):
        table_manager = Mock(changelog_topics={'bar'})
        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))
        assert set(protocol_assignment) == {'foo', 'bar'}
        assert protocol_assignment['foo'] == [0, 1]
        assert sorted(protocol_assignment['bar']) == [0, 1]
        # original assignment is not mutated
        assert assignment.actives == {'foo': [0, 1], 'bar': [0]}

    def test_kafka_protocol_assignment_standby_only_changelog(self):
        assignment = ClientAssignment(
            actives={'foo': [0]},
            standbys={'changelog': [1, 2]},
        )
        table_manager = Mock(changelog_topics={'changelog'})
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0],
            'changelog': [1, 2],
        }

    def test_kafka_protocol_assignment_no_changelogs(self, *, assignment):
        table_manager = Mock(changelog_topics=set())
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1], 'bar': [0],
        }

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0, 1}, standbys={2}, topics={'foo', 'bar'}))
        assert sorted(assignment.actives['foo']) == [0, 1]
        assert sorted(assignment.actives['bar']) == [0, 1]
        assert assignment.standbys['foo'] == [2]
        assert assignment.standbys['bar'] == [2]

    def test_add_copartitioned_assignment_already_assigned(self, *,
                                                           assignment):
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={0}, standbys=set(), topics={'foo'}))

    def test_copartitioned_assignment(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copartitioned.topics == {'foo', 'bar'}
        # takes the first valid partition set found for the group
        assert copartitioned.actives in ({0, 1}, {0})
        assert copartitioned.actives.isdisjoint(copartitioned.standbys)

    def test_copartitioned_assignment_unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'baz'})
        assert copartitioned.actives == set()
        assert copartitioned.standbys == set()
        assert copartitioned.topics == {'baz'}

    def test_copartitioned_assignment_validates(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]},
            standbys={'foo': [1, 2]},
        )
        copartitioned = assignment.copartitioned_assignment({'foo'})
        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_copartitioned_assignment_is_a_copy(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo'})
        copartitioned.assign_partition(303, active=True)
        assert 303 not in assignment.actives['foo']


class test_ClientMetadata:

    @pytest.fixture
    def metadata(self):
        return ClientMetadata(
            assignment=ClientAssignment(
                actives={'foo': [0]}, standbys={'foo': [1]}),
            url='http://localhost:6066',
            changelog_distribution={
                'http://localhost:6066': {'changelog': [0, 1]},
            },
            topic_groups={'foo': 0},
        )

    def test_roundtrip_dumps_loads(self, *, metadata):
        restored = ClientMetadata.loads(metadata.dumps())
        assert restored == metadata
        assert restored.assignment == metadata.assignment
        assert restored.assignment.active_tps == {TP('foo', 0)}
        assert restored.url == 'http://localhost:6066'
        assert restored.changelog_distribution == (
            metadata.changelog_distribution)
        assert dict(restored.topic_groups) == {'foo': 0}

    def test_topic_groups_defaults_to_empty(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://localhost:6066',
            changelog_distribution={},
        )
        assert metadata.topic_groups == {}
