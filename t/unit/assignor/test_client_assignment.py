import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    def test_validate_removes_standby_duplicates(self):
        assignment = CopartitionedAssignment(
            actives={1, 2}, standbys={2, 3}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {1, 2}
        assert assignment.standbys == {3}

    def test_validate_keeps_disjoint_assignment(self):
        assignment = CopartitionedAssignment(
            actives={1}, standbys={2}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {1}
        assert assignment.standbys == {2}

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(actives={1, 2}, standbys={3})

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

        assignment.assign_partition(1, active=True)
        assignment.assign_partition(2, active=False)
        assert assignment.actives == {1}
        assert assignment.standbys == {2}

        assignment.unassign_partition(1, active=True)
        assert assignment.actives == set()

        with pytest.raises(KeyError):
            assignment.unassign_partition(1, active=True)

    def test_pop_partition(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        assert assignment.pop_partition(active=True) == 1
        assert not assignment.actives
        assert assignment.pop_partition(active=False) == 2
        assert not assignment.standbys

    def test_partition_assigned(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        assert assignment.partition_assigned(1, active=True)
        assert not assignment.partition_assigned(2, active=True)
        assert assignment.partition_assigned(2, active=False)
        assert not assignment.partition_assigned(1, active=False)

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3}, standbys={4, 5, 6, 7})

        assignment.unassign_extras(capacity=2, replicas=1)

        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2
        assert assignment.actives.issubset({0, 1, 2, 3})
        assert assignment.standbys.issubset({4, 5, 6, 7})

    def test_unassign_extras__standby_capacity_scales_with_replicas(self):
        assignment = CopartitionedAssignment(
            actives={0}, standbys={1, 2, 3, 4, 5})

        assignment.unassign_extras(capacity=2, replicas=2)

        assert assignment.actives == {0}
        assert len(assignment.standbys) == 4

    def test_unassign_extras__within_capacity_is_noop(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assignment.unassign_extras(capacity=2, replicas=1)

        assert assignment.actives == {0}
        assert assignment.standbys == {1}

    def test_promote_standby_to_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assignment.promote_standby_to_active(1)

        assert assignment.actives == {0, 1}
        assert assignment.standbys == set()

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(2)

    def test_can_assign__active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(1, active=True)
        assert assignment.can_assign(2, active=True)

    def test_can_assign__standby_never_shadows_own_active(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1})

        assert not assignment.can_assign(0, active=False)
        assert not assignment.can_assign(1, active=False)
        assert assignment.can_assign(2, active=False)

    def test_repr(self):
        assert repr(CopartitionedAssignment(actives={0}))


class test_ClientAssignment:

    @pytest.fixture()
    def assignment(self):
        return ClientAssignment(
            actives={'foo': [0, 2], 'bar': [0]},
            standbys={'foo': [1]},
        )

    def test_active_tps(self, *, assignment):
        assert assignment.active_tps == {
            TP('foo', 0), TP('foo', 2), TP('bar', 0)}

    def test_standby_tps(self, *, assignment):
        assert assignment.standby_tps == {TP('foo', 1)}

    def test_kafka_protocol_assignment__standbys_only_for_changelogs(
            self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'foo'}

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        assert sorted(protocol_assignment['foo']) == [0, 1, 2]
        assert protocol_assignment['bar'] == [0]

    def test_kafka_protocol_assignment__no_changelog_topics(
            self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = set()

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        assert sorted(protocol_assignment['foo']) == [0, 2]
        assert protocol_assignment['bar'] == [0]

    def test_kafka_protocol_assignment__does_not_mutate_actives(
            self, *, assignment):
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'foo'}

        assignment.kafka_protocol_assignment(table_manager)

        assert assignment.actives == {'foo': [0, 2], 'bar': [0]}

    def test_kafka_protocol_assignment__standby_only_topic(self):
        assignment = ClientAssignment(
            actives={}, standbys={'changelog': [0, 1]})
        table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = {'changelog'}

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        assert sorted(protocol_assignment['changelog']) == [0, 1]

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})

        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo', 'bar'}))

        assert sorted(assignment.actives) == ['bar', 'foo']
        assert assignment.actives['foo'] == [0]
        assert assignment.standbys['bar'] == [1]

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
        copartitioned = assignment.copartitioned_assignment({'foo'})

        assert copartitioned.topics == {'foo'}
        assert copartitioned.actives == {0, 2}
        assert copartitioned.standbys == {1}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'xuz'})

        assert copartitioned.actives == set()
        assert copartitioned.standbys == set()

    def test_copartitioned_assignment__validates(self):
        # A standby that is also active for the copartitioned group
        # must be dropped from the standby set.
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [1, 2]})

        copartitioned = assignment.copartitioned_assignment({'foo'})

        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_copartitioned_assignment__skips_empty_topic_assignment(self):
        # Topics are copartitioned, so the first non-empty partition set
        # is used for the whole group.
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]}, standbys={})

        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        assert copartitioned.actives == {3}


class test_ClientMetadata:

    def test_topic_groups_defaults_to_empty_mapping(self):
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
