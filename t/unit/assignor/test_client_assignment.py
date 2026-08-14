import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    def test_empty_constructor(self):
        assignment = CopartitionedAssignment()
        assert assignment.actives == set()
        assert assignment.standbys == set()
        assert assignment.topics == set()

    def test_validate_removes_standbys_colocated_with_actives(self):
        assignment = CopartitionedAssignment(
            actives={1, 2}, standbys={2, 3}, topics={'foo'})
        assignment.validate()
        assert assignment.actives == {1, 2}
        assert assignment.standbys == {3}

    def test_validate_keeps_disjoint_assignment(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})
        assignment.validate()
        assert assignment.actives == {1}
        assert assignment.standbys == {2}

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(actives={0, 1, 2}, standbys={3})
        assert assignment.num_assigned(active=True) == 3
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
        assignment = CopartitionedAssignment(topics={'foo'})
        assignment.assign_partition(3, active=True)
        assignment.assign_partition(4, active=False)
        assert assignment.actives == {3}
        assert assignment.standbys == {4}

        # assigning twice is idempotent (sets)
        assignment.assign_partition(3, active=True)
        assert assignment.actives == {3}

        assignment.unassign_partition(3, active=True)
        assert assignment.actives == set()
        assignment.unassign_partition(4, active=False)
        assert assignment.standbys == set()

    def test_unassign_partition__not_assigned(self):
        assignment = CopartitionedAssignment()
        with pytest.raises(KeyError):
            assignment.unassign_partition(3, active=True)

    def test_pop_partition(self):
        assignment = CopartitionedAssignment(actives={7}, standbys={8})
        assert assignment.pop_partition(active=True) == 7
        assert assignment.actives == set()
        assert assignment.pop_partition(active=False) == 8
        assert assignment.standbys == set()

    def test_pop_partition__empty(self):
        with pytest.raises(KeyError):
            CopartitionedAssignment().pop_partition(active=True)

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3}, standbys={4, 5, 6})
        assignment.unassign_extras(capacity=2, replicas=1)
        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2
        assert assignment.actives.issubset({0, 1, 2, 3})
        assert assignment.standbys.issubset({4, 5, 6})

    def test_unassign_extras__within_capacity(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assignment.unassign_extras(capacity=3, replicas=2)
        assert assignment.actives == {0}
        assert assignment.standbys == {1}

    def test_unassign_extras__no_replicas_drops_all_standbys(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})
        assignment.unassign_extras(capacity=1, replicas=0)
        assert assignment.actives == {0}
        assert assignment.standbys == set()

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
        assert assignment.standbys == set()

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(2)

    def test_get_assigned_partitions_returns_live_set(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert assignment.get_assigned_partitions(True) is assignment.actives
        assert assignment.get_assigned_partitions(False) is assignment.standbys

    def test_can_assign_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(1, active=True)
        assert assignment.can_assign(2, active=True)

    def test_can_assign_standby_not_colocated_with_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        # cannot be standby for a partition we are active for
        assert not assignment.can_assign(0, active=False)
        # already standby
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_repr(self):
        assert repr(CopartitionedAssignment(actives={0}))


class test_ClientAssignment:

    @pytest.fixture()
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0]},
            standbys={'foo': [2], 'baz': [3]},
        )

    def test_active_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0),
        }

    def test_standby_tps(self, *, assignment):
        assert assignment.standby_tps == {TP('foo', 2), TP('baz', 3)}

    def test_kafka_protocol_assignment__no_changelogs(self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = set()
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1],
            'bar': [0],
        }
        # original assignment is not mutated
        assert assignment.actives == {'foo': [0, 1], 'bar': [0]}

    def test_kafka_protocol_assignment__standby_changelogs(self, *,
                                                           assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'foo', 'baz'}
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1, 2],  # standby appended to actives
            'bar': [0],
            'baz': [3],        # new entry created for changelog standby
        }
        assert assignment.actives == {'foo': [0, 1], 'bar': [0]}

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

    def test_add_copartitioned_assignment__standby_topic_conflicts(self):
        assignment = ClientAssignment(actives={}, standbys={'foo': [0]})
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, topics={'foo'}))

    def test_copartitioned_assignment(self, *, assignment):
        copart = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copart.topics == {'foo', 'bar'}
        # first topic with a non-empty assignment wins
        assert copart.actives in ({0, 1}, {0})
        assert copart.standbys == {2}

    def test_copartitioned_assignment__validates(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [1, 2]})
        copart = assignment.copartitioned_assignment({'foo'})
        assert copart.actives == {0, 1}
        assert copart.standbys == {2}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copart = assignment.copartitioned_assignment({'nonexisting'})
        assert copart.actives == set()
        assert copart.standbys == set()
        assert copart.topics == {'nonexisting'}

    def test_copartitioned_assignment_roundtrip(self):
        assignment = ClientAssignment(actives={}, standbys={})
        copart = CopartitionedAssignment(
            actives={0, 3}, standbys={1}, topics={'foo', 'bar'})
        assignment.add_copartitioned_assignment(copart)
        assert assignment.copartitioned_assignment({'foo', 'bar'}).actives == {
            0, 3}
        assert assignment.copartitioned_assignment(
            {'foo', 'bar'}).standbys == {1}

    def test_serialization_roundtrip(self, *, assignment):
        restored = ClientAssignment.loads(assignment.dumps())
        assert restored == assignment
        assert restored.active_tps == assignment.active_tps
        assert restored.standby_tps == assignment.standby_tps


class test_ClientMetadata:

    @pytest.fixture()
    def metadata(self):
        return ClientMetadata(
            assignment=ClientAssignment(
                actives={'foo': [0]}, standbys={'foo': [1]}),
            url='http://localhost:6066',
            changelog_distribution={
                'http://localhost:6066': {'foo-changelog': [0]},
            },
            topic_groups={'foo': 0},
        )

    def test_topic_groups_defaults_to_empty(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://localhost:6066',
            changelog_distribution={},
        )
        assert metadata.topic_groups == {}

    def test_serialization_roundtrip(self, *, metadata):
        restored = ClientMetadata.loads(metadata.dumps())
        assert restored == metadata
        assert isinstance(restored.assignment, ClientAssignment)
        assert restored.assignment.active_tps == {TP('foo', 0)}
        assert restored.topic_groups == {'foo': 0}
        assert restored.changelog_distribution == (
            metadata.changelog_distribution)
