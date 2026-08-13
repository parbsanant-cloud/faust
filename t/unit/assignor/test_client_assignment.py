import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.types import TP
from mode.utils.mocks import Mock


class test_CopartitionedAssignment:

    def test_validate_removes_standbys_also_active(self):
        assignment = CopartitionedAssignment(
            actives={1, 2}, standbys={2, 3}, topics={'foo'})

        assignment.validate()

        assert assignment.actives == {1, 2}
        assert assignment.standbys == {3}

    def test_num_assigned(self):
        assignment = CopartitionedAssignment(actives={1, 2}, standbys={3})

        assert assignment.num_assigned(active=True) == 2
        assert assignment.num_assigned(active=False) == 1

    def test_get_unassigned(self):
        assignment = CopartitionedAssignment(actives={0, 2}, standbys={1})

        assert assignment.get_unassigned(4, active=True) == {1, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 2, 3}

    def test_get_unassigned__partition_out_of_range(self):
        assignment = CopartitionedAssignment(actives={0, 7})

        with pytest.raises(AssertionError):
            assignment.get_unassigned(4, active=True)

    def test_assign_unassign_pop_partition(self):
        assignment = CopartitionedAssignment()

        assignment.assign_partition(1, active=True)
        assignment.assign_partition(2, active=False)
        assert assignment.actives == {1}
        assert assignment.standbys == {2}

        assignment.unassign_partition(1, active=True)
        assert assignment.actives == set()

        assert assignment.pop_partition(active=False) == 2
        assert assignment.standbys == set()

    def test_unassign_partition__not_assigned(self):
        assignment = CopartitionedAssignment(actives={1})

        with pytest.raises(KeyError):
            assignment.unassign_partition(2, active=True)

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3}, standbys={0, 1, 2, 3})

        assignment.unassign_extras(capacity=2, replicas=1)

        assert len(assignment.actives) == 2
        assert len(assignment.standbys) == 2

    def test_unassign_extras__zero_replicas_drops_all_standbys(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})

        assignment.unassign_extras(capacity=3, replicas=0)

        assert assignment.actives == {0}
        assert assignment.standbys == set()

    def test_partition_assigned(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        assert assignment.partition_assigned(1, active=True)
        assert not assignment.partition_assigned(2, active=True)
        assert assignment.partition_assigned(2, active=False)
        assert not assignment.partition_assigned(1, active=False)

    def test_promote_standby_to_active(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        assignment.promote_standby_to_active(2)

        assert assignment.actives == {1, 2}
        assert assignment.standbys == set()

    def test_promote_standby_to_active__not_standby(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(3)

    def test_can_assign__active(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        assert not assignment.can_assign(1, active=True)
        assert assignment.can_assign(2, active=True)
        assert assignment.can_assign(3, active=True)

    def test_can_assign__standby_not_when_active(self):
        assignment = CopartitionedAssignment(actives={1}, standbys={2})

        # cannot be standby for a partition we are already active for
        assert not assignment.can_assign(1, active=False)
        assert not assignment.can_assign(2, active=False)
        assert assignment.can_assign(3, active=False)

    def test_repr(self):
        assert repr(CopartitionedAssignment(actives={1}))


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

    def test_kafka_protocol_assignment(self, *, assignment):
        table_manager = Mock(changelog_topics={'foo', 'baz'})

        protocol_assignment = dict(
            assignment.kafka_protocol_assignment(table_manager))

        # standbys are only included for changelog topics, and are
        # merged into the actives for the same topic.
        assert sorted(protocol_assignment['foo']) == [0, 1, 2]
        assert protocol_assignment['bar'] == [0]
        assert protocol_assignment['baz'] == [3]

    def test_kafka_protocol_assignment__no_changelogs(self, *, assignment):
        table_manager = Mock(changelog_topics=set())

        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1],
            'bar': [0],
        }

    def test_kafka_protocol_assignment__does_not_mutate_actives(
            self, *, assignment):
        table_manager = Mock(changelog_topics={'foo', 'baz'})

        assignment.kafka_protocol_assignment(table_manager)

        assert assignment.actives == {'foo': [0, 1], 'bar': [0]}

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})

        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0}, standbys={1}, topics={'foo', 'bar'}))

        assert sorted(assignment.actives) == ['bar', 'foo']
        assert assignment.actives['foo'] == [0]
        assert assignment.actives['bar'] == [0]
        assert assignment.standbys['foo'] == [1]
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
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        assert copartitioned.topics == {'foo', 'bar'}
        assert copartitioned.actives in ({0, 1}, {0})
        assert copartitioned.standbys == {2}

    def test_copartitioned_assignment__uses_first_valid_topic(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]}, standbys={})

        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})

        # empty assignments are skipped in favour of a valid one
        assert copartitioned.actives == {3}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'xuz'})

        assert copartitioned.actives == set()
        assert copartitioned.standbys == set()
        assert copartitioned.topics == {'xuz'}

    def test_copartitioned_assignment__is_validated(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [1, 2]})

        copartitioned = assignment.copartitioned_assignment({'foo'})

        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_roundtrip(self, *, assignment):
        restored = ClientAssignment.loads(assignment.dumps())

        assert restored.active_tps == assignment.active_tps
        assert restored.standby_tps == assignment.standby_tps


class test_ClientMetadata:

    def test_topic_groups_defaults_to_empty(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={}, standbys={}),
            url='http://foo:6066',
            changelog_distribution={},
        )

        assert metadata.topic_groups == {}

    def test_roundtrip(self):
        metadata = ClientMetadata(
            assignment=ClientAssignment(
                actives={'foo': [0]}, standbys={'foo': [1]}),
            url='http://foo:6066',
            changelog_distribution={'http://foo:6066': {'foo': [0]}},
            topic_groups={'foo': 0},
        )

        restored = ClientMetadata.loads(metadata.dumps())

        assert restored.url == metadata.url
        assert restored.topic_groups == {'foo': 0}
        assert restored.changelog_distribution == {
            'http://foo:6066': {'foo': [0]},
        }
        assert restored.assignment.actives == {'foo': [0]}
        assert restored.assignment.standbys == {'foo': [1]}
