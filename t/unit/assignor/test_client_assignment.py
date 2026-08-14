import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    def test_validate_removes_standbys_that_are_actives(self):
        assignment = CopartitionedAssignment(
            actives={0, 1}, standbys={1, 2}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(actives={0, 3}, standbys={1})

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

    def test_assign_unassign_pop(self):
        assignment = CopartitionedAssignment()

        assignment.assign_partition(3, active=True)
        assignment.assign_partition(3, active=False)
        assert assignment.actives == {3}
        assert assignment.standbys == {3}

        assignment.unassign_partition(3, active=False)
        assert assignment.standbys == set()

        assert assignment.pop_partition(active=True) == 3
        assert not assignment.actives

    def test_unassign_partition__not_assigned(self):
        with pytest.raises(KeyError):
            CopartitionedAssignment().unassign_partition(0, active=True)

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3}, standbys={4, 5, 6, 7, 8})

        assignment.unassign_extras(capacity=2, replicas=2)

        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 4
        assert assignment.actives.issubset({0, 1, 2, 3})
        assert assignment.standbys.issubset({4, 5, 6, 7, 8})

    def test_unassign_extras__within_capacity(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})

        assignment.unassign_extras(capacity=2, replicas=1)

        assert assignment.actives == {0}
        assert assignment.standbys == {1, 2}

    def test_unassign_extras__no_replicas_drops_all_standbys(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})

        assignment.unassign_extras(capacity=4, replicas=0)

        assert assignment.actives == {0}
        assert not assignment.standbys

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

    def test_can_assign__active_already_assigned(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(2, active=True)

    def test_can_assign__active_may_be_promoted_from_standby(self):
        assignment = CopartitionedAssignment(standbys={1})

        assert assignment.can_assign(1, active=True)

    def test_can_assign__standby_never_colocated_with_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_repr(self):
        assert repr(CopartitionedAssignment(topics={'foo'}))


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

    def test_kafka_protocol_assignment__only_changelog_standbys(
            self, *, assignment):
        table_manager = Mock(changelog_topics={'baz'})

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        assert protocol_assignment == {
            'foo': [0, 1],
            'bar': [0],
            'baz': [3],
        }

    def test_kafka_protocol_assignment__standbys_extend_actives(self):
        assignment = ClientAssignment(
            actives={'changelog': [0]}, standbys={'changelog': [1, 2]})
        table_manager = Mock(changelog_topics={'changelog'})

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        assert protocol_assignment == {'changelog': [0, 1, 2]}
        # the assignment itself must not be modified.
        assert assignment.actives == {'changelog': [0]}

    def test_add_copartitioned_assignment(self, *, assignment):
        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={1}, standbys={2}, topics={'xuz'}))

        assert assignment.actives['xuz'] == [1]
        assert assignment.standbys['xuz'] == [2]

    def test_add_copartitioned_assignment__already_assigned(
            self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, topics={'foo'}))

    def test_add_copartitioned_assignment__already_standby(
            self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(CopartitionedAssignment(
                actives={1}, topics={'baz'}))

    def test_copartitioned_assignment(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0, 1]},
            standbys={'foo': [2], 'bar': [2]},
        )

        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        assert copartitioned.topics == {'foo', 'bar'}
        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_copartitioned_assignment__uses_first_nonempty_topic(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]},
            standbys={},
        )

        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        assert copartitioned.actives == {3}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'unknown'})

        assert not copartitioned.actives
        assert not copartitioned.standbys
        assert copartitioned.topics == {'unknown'}

    def test_copartitioned_assignment__is_validated(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]},
            standbys={'foo': [1, 2]},
        )

        copartitioned = assignment.copartitioned_assignment({'foo'})

        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_roundtrip(self, *, assignment):
        restored = ClientAssignment.loads(
            assignment.dumps(), serializer='json')

        assert restored == assignment


class test_ClientMetadata:

    def test_topic_groups_defaults_to_empty_mapping(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://localhost:6066',
            changelog_distribution={},
        )

        assert metadata.topic_groups == {}

    def test_roundtrip(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(
                actives={'foo': [0]}, standbys={'foo': [1]}),
            url='http://localhost:6066',
            changelog_distribution={
                'http://localhost:6066': {'changelog': [0]},
            },
            topic_groups={'foo': 0},
        )

        restored = ClientMetadata.loads(metadata.dumps(), serializer='json')

        assert restored.url == metadata.url
        assert restored.assignment.actives == {'foo': [0]}
        assert restored.assignment.standbys == {'foo': [1]}
        assert restored.changelog_distribution == (
            metadata.changelog_distribution)
        assert restored.topic_groups == {'foo': 0}
