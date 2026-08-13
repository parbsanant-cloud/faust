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

    def test_validate_removes_standbys_that_are_active(self):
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
        assignment = CopartitionedAssignment(actives={1, 2, 3}, standbys={4})
        assert assignment.num_assigned(active=True) == 3
        assert assignment.num_assigned(active=False) == 1

    def test_get_assigned_partitions(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})
        assert assignment.get_assigned_partitions(active=True) is \
            assignment.actives
        assert assignment.get_assigned_partitions(active=False) is \
            assignment.standbys

    def test_get_unassigned(self):
        assignment = CopartitionedAssignment(actives={0, 2}, standbys={1})
        assert assignment.get_unassigned(4, active=True) == {1, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 2, 3}

    def test_get_unassigned__partition_out_of_range(self):
        assignment = CopartitionedAssignment(actives={0, 5})
        with pytest.raises(AssertionError):
            assignment.get_unassigned(2, active=True)

    def test_assign_and_unassign_partition(self):
        assignment = CopartitionedAssignment()
        assignment.assign_partition(3, active=True)
        assignment.assign_partition(4, active=False)
        assert assignment.actives == {3}
        assert assignment.standbys == {4}
        assignment.unassign_partition(3, active=True)
        assert assignment.actives == set()
        with pytest.raises(KeyError):
            assignment.unassign_partition(3, active=True)

    def test_pop_partition(self):
        assignment = CopartitionedAssignment(actives={7}, standbys={8})
        assert assignment.pop_partition(active=True) == 7
        assert not assignment.actives
        assert assignment.pop_partition(active=False) == 8
        assert not assignment.standbys

    def test_partition_assigned(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})
        assert assignment.partition_assigned(1, active=True)
        assert not assignment.partition_assigned(2, active=True)
        assert assignment.partition_assigned(2, active=False)
        assert not assignment.partition_assigned(1, active=False)

    @pytest.mark.parametrize('capacity,replicas,num_actives,num_standbys', [
        (2, 0, 2, 0),
        (2, 1, 2, 2),
        (1, 2, 1, 2),
        (4, 4, 4, 4),
        (0, 3, 0, 0),
    ])
    def test_unassign_extras(self, capacity, replicas,
                             num_actives, num_standbys):
        assignment = CopartitionedAssignment(
            actives=set(range(4)), standbys=set(range(4, 8)))
        assignment.unassign_extras(capacity, replicas)
        assert len(assignment.actives) == num_actives
        assert len(assignment.standbys) == num_standbys
        # only ever removes partitions, never adds new ones
        assert assignment.actives.issubset(set(range(4)))
        assert assignment.standbys.issubset(set(range(4, 8)))

    def test_unassign_extras__keeps_assignment_within_capacity(self):
        assignment = CopartitionedAssignment(actives={0, 1}, standbys={2})
        assignment.unassign_extras(capacity=2, replicas=1)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_promote_standby_to_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})
        assignment.promote_standby_to_active(1)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(2)

    def test_can_assign__active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        assert not assignment.can_assign(0, active=True)
        # a standby may be promoted to active
        assert assignment.can_assign(1, active=True)
        assert assignment.can_assign(2, active=True)

    def test_can_assign__standby(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})
        # cannot be standby for a partition we are already active for
        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_repr(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo'})
        assert 'CopartitionedAssignment' in repr(assignment)
        assert 'foo' in repr(assignment)


class test_ClientAssignment:

    @pytest.fixture()
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0, 1]},
            standbys={'foo': [2], 'bar': [2]},
        )

    def test_active_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0), TP('bar', 1),
        }

    def test_standby_tps(self, *, assignment):
        assert assignment.standby_tps == {TP('foo', 2), TP('bar', 2)}

    def test_kafka_protocol_assignment(self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'bar'}
        res = dict(assignment.kafka_protocol_assignment(table_manager))
        # standbys are only included for changelog topics
        assert sorted(res['foo']) == [0, 1]
        assert sorted(res['bar']) == [0, 1, 2]
        # the original assignment is not mutated
        assert assignment.actives['bar'] == [0, 1]

    def test_kafka_protocol_assignment__standby_only_topic(self):
        assignment = ClientAssignment(
            actives={}, standbys={'changelog': [0, 1]})
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'changelog'}
        res = dict(assignment.kafka_protocol_assignment(table_manager))
        assert sorted(res['changelog']) == [0, 1]

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo', 'bar'}))
        assert set(assignment.actives['foo']) == {0}
        assert set(assignment.actives['bar']) == {0}
        assert set(assignment.standbys['foo']) == {1}
        assert set(assignment.standbys['bar']) == {1}

    def test_add_copartitioned_assignment__already_assigned(self, *,
                                                            assignment):
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={0}, topics={'foo'}))

    def test_copartitioned_assignment(self, *, assignment):
        copart = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copart.topics == {'foo', 'bar'}
        assert copart.actives == {0, 1}
        assert copart.standbys == {2}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copart = assignment.copartitioned_assignment({'baz'})
        assert copart.actives == set()
        assert copart.standbys == set()

    def test_copartitioned_assignment__is_validated(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [1, 2]})
        copart = assignment.copartitioned_assignment({'foo'})
        assert copart.actives == {0, 1}
        assert copart.standbys == {2}

    def test_colocated_partitions__first_valid_topic_wins(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]}, standbys={})
        assert assignment._colocated_partitions(
            {'foo', 'bar'}, active=True) == {3}

    def test_round_trip_serialization(self, *, assignment):
        payload = assignment.dumps(serializer='json')
        restored = ClientAssignment.loads(payload, serializer='json')
        assert restored == assignment
        assert restored.active_tps == assignment.active_tps
        assert restored.standby_tps == assignment.standby_tps


class test_ClientMetadata:

    def test_topic_groups_defaults_to_empty(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://localhost:6066',
            changelog_distribution={},
        )
        assert metadata.topic_groups == {}

    def test_round_trip_serialization(self):
        assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'foo': [1]})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://localhost:6066',
            changelog_distribution={'http://localhost:6066': {'foo': [0]}},
            topic_groups={'foo': 0},
        )
        restored = ClientMetadata.loads(
            metadata.dumps(serializer='json'), serializer='json')
        assert restored.url == metadata.url
        assert restored.assignment == assignment
        assert restored.changelog_distribution == \
            metadata.changelog_distribution
        assert restored.topic_groups == {'foo': 0}
