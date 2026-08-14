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

    def test_constructor__defaults(self):
        assignment = CopartitionedAssignment()
        assert assignment.actives == set()
        assert assignment.standbys == set()
        assert assignment.topics == set()

    def test_constructor__arguments(self, *, assignment):
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}
        assert assignment.topics == {'foo', 'bar'}

    def test_validate__removes_standbys_that_are_active(self):
        assignment = CopartitionedAssignment(actives={0, 1}, standbys={1, 2})
        assignment.validate()
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2}

    def test_validate__disjoint_is_noop(self, *, assignment):
        assignment.validate()
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}

    def test_num_assigned(self, *, assignment):
        assert assignment.num_assigned(active=True) == 2
        assert assignment.num_assigned(active=False) == 2
        assignment.actives.clear()
        assert assignment.num_assigned(active=True) == 0

    def test_get_unassigned(self, *, assignment):
        assert assignment.get_unassigned(4, active=True) == {2, 3}
        assert assignment.get_unassigned(4, active=False) == {0, 1}
        assert assignment.get_unassigned(6, active=True) == {2, 3, 4, 5}

    def test_get_unassigned__no_unassigned(self):
        assignment = CopartitionedAssignment(actives={0, 1})
        assert assignment.get_unassigned(2, active=True) == set()

    def test_get_unassigned__too_few_partitions(self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.get_unassigned(2, active=False)

    def test_pop_partition(self, *, assignment):
        partition = assignment.pop_partition(active=True)
        assert partition in {0, 1}
        assert partition not in assignment.actives
        assert len(assignment.actives) == 1

        standby = assignment.pop_partition(active=False)
        assert standby in {2, 3}
        assert standby not in assignment.standbys

    def test_pop_partition__empty(self):
        with pytest.raises(KeyError):
            CopartitionedAssignment().pop_partition(active=True)

    def test_unassign_partition(self, *, assignment):
        assignment.unassign_partition(0, active=True)
        assert assignment.actives == {1}
        assignment.unassign_partition(2, active=False)
        assert assignment.standbys == {3}

    def test_unassign_partition__not_assigned(self, *, assignment):
        with pytest.raises(KeyError):
            assignment.unassign_partition(2, active=True)

    def test_assign_partition(self, *, assignment):
        assignment.assign_partition(9, active=True)
        assert assignment.actives == {0, 1, 9}
        assignment.assign_partition(9, active=False)
        assert assignment.standbys == {2, 3, 9}

    def test_assign_partition__idempotent(self, *, assignment):
        assignment.assign_partition(0, active=True)
        assert assignment.actives == {0, 1}

    def test_unassign_extras(self):
        assignment = CopartitionedAssignment(
            actives={0, 1, 2, 3},
            standbys={4, 5, 6, 7},
        )
        assignment.unassign_extras(capacity=2, replicas=1)
        assert len(assignment.actives) == 2
        assert assignment.actives.issubset({0, 1, 2, 3})
        assert len(assignment.standbys) == 2
        assert assignment.standbys.issubset({4, 5, 6, 7})

    def test_unassign_extras__no_replicas_drops_all_standbys(self):
        assignment = CopartitionedAssignment(actives={0}, standbys={1, 2})
        assignment.unassign_extras(capacity=1, replicas=0)
        assert assignment.actives == {0}
        assert assignment.standbys == set()

    def test_unassign_extras__zero_capacity(self, *, assignment):
        assignment.unassign_extras(capacity=0, replicas=3)
        assert assignment.actives == set()
        assert assignment.standbys == set()

    def test_unassign_extras__within_capacity(self, *, assignment):
        assignment.unassign_extras(capacity=2, replicas=1)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}

    def test_partition_assigned(self, *, assignment):
        assert assignment.partition_assigned(0, active=True)
        assert not assignment.partition_assigned(2, active=True)
        assert assignment.partition_assigned(2, active=False)
        assert not assignment.partition_assigned(0, active=False)

    def test_promote_standby_to_active(self, *, assignment):
        assignment.promote_standby_to_active(2)
        assert assignment.standbys == {3}
        assert assignment.actives == {0, 1, 2}

    def test_promote_standby_to_active__not_standby(self, *, assignment):
        with pytest.raises(AssertionError):
            assignment.promote_standby_to_active(0)
        assert assignment.actives == {0, 1}
        assert assignment.standbys == {2, 3}

    def test_get_assigned_partitions(self, *, assignment):
        assert assignment.get_assigned_partitions(
            active=True) is assignment.actives
        assert assignment.get_assigned_partitions(
            active=False) is assignment.standbys

    def test_can_assign__active(self, *, assignment):
        assert not assignment.can_assign(0, active=True)
        assert assignment.can_assign(2, active=True)
        assert assignment.can_assign(9, active=True)

    def test_can_assign__standby(self, *, assignment):
        # cannot be standby for a partition we are active for
        assert not assignment.can_assign(0, active=False)
        # cannot be standby twice
        assert not assignment.can_assign(2, active=False)
        assert assignment.can_assign(9, active=False)

    def test_repr(self, *, assignment):
        assert repr(assignment)
        assert 'CopartitionedAssignment' in repr(assignment)


class test_ClientAssignment:

    @pytest.fixture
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

    def test_tps__empty(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assert assignment.active_tps == set()
        assert assignment.standby_tps == set()

    def test_kafka_protocol_assignment(self, *, assignment):
        table_manager = Mock(changelog_topics={'bar'})
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1],
            'bar': [0, 1, 2],
        }
        # original assignment is left untouched
        assert assignment.actives == {'foo': [0, 1], 'bar': [0, 1]}

    def test_kafka_protocol_assignment__no_changelogs(self, *, assignment):
        table_manager = Mock(changelog_topics=set())
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [0, 1],
            'bar': [0, 1],
        }

    def test_kafka_protocol_assignment__standby_only_topic(self):
        assignment = ClientAssignment(actives={}, standbys={'foo': [3]})
        table_manager = Mock(changelog_topics={'foo'})
        assert dict(assignment.kafka_protocol_assignment(table_manager)) == {
            'foo': [3],
        }

    def test_add_copartitioned_assignment(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assignment.add_copartitioned_assignment(CopartitionedAssignment(
            actives={0, 1}, standbys={2}, topics={'foo', 'bar'},
        ))
        assert sorted(assignment.actives['foo']) == [0, 1]
        assert sorted(assignment.actives['bar']) == [0, 1]
        assert assignment.standbys['foo'] == [2]
        assert assignment.standbys['bar'] == [2]

    def test_add_copartitioned_assignment__no_partitions(self):
        assignment = ClientAssignment(actives={}, standbys={})
        assignment.add_copartitioned_assignment(
            CopartitionedAssignment(topics={'foo'}))
        assert assignment.actives == {'foo': []}
        assert assignment.standbys == {'foo': []}

    def test_add_copartitioned_assignment__already_assigned(self, *,
                                                            assignment):
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(
                CopartitionedAssignment(actives={0}, topics={'foo'}))

    def test_add_copartitioned_assignment__standby_topic_assigned(self):
        assignment = ClientAssignment(actives={}, standbys={'foo': [0]})
        with pytest.raises(AssertionError):
            assignment.add_copartitioned_assignment(
                CopartitionedAssignment(actives={1}, topics={'foo'}))

    def test_copartitioned_assignment(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}
        assert copartitioned.topics == {'foo', 'bar'}

    def test_copartitioned_assignment__unknown_topics(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'baz'})
        assert copartitioned.actives == set()
        assert copartitioned.standbys == set()
        assert copartitioned.topics == {'baz'}

    def test_copartitioned_assignment__skips_empty_topics(self):
        assignment = ClientAssignment(
            actives={'foo': [], 'bar': [3]},
            standbys={'foo': [], 'bar': [4]},
        )
        copartitioned = assignment.copartitioned_assignment({'foo', 'bar'})
        assert copartitioned.actives == {3}
        assert copartitioned.standbys == {4}

    def test_copartitioned_assignment__is_validated(self):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]},
            standbys={'foo': [1, 2]},
        )
        copartitioned = assignment.copartitioned_assignment({'foo'})
        assert copartitioned.actives == {0, 1}
        assert copartitioned.standbys == {2}

    def test_copartitioned_assignment__is_a_copy(self, *, assignment):
        copartitioned = assignment.copartitioned_assignment({'foo'})
        copartitioned.assign_partition(9, active=True)
        assert 9 not in assignment.actives['foo']

    def test_roundtrip__serialization(self, *, assignment):
        restored = ClientAssignment.loads(assignment.dumps())
        assert isinstance(restored, ClientAssignment)
        assert restored == assignment
        assert restored.actives == assignment.actives
        assert restored.standbys == assignment.standbys

    def test_roundtrip__from_data(self, *, assignment):
        payload = assignment.asdict()
        assert payload == {
            'actives': {'foo': [0, 1], 'bar': [0, 1]},
            'standbys': {'foo': [2], 'bar': [2]},
        }
        assert ClientAssignment.from_data(payload) == assignment


class test_ClientMetadata:

    @pytest.fixture
    def assignment(self):
        return ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})

    @pytest.fixture
    def metadata(self, *, assignment):
        return ClientMetadata(
            assignment=assignment,
            url='localhost:6066',
            changelog_distribution={'localhost:6066': {'foo': [1]}},
            topic_groups={'foo': 0},
        )

    def test_post_init__topic_groups_default(self, *, assignment):
        metadata = ClientMetadata(
            assignment=assignment,
            url='localhost:6066',
            changelog_distribution={},
        )
        assert metadata.topic_groups == {}

    def test_attributes(self, *, metadata, assignment):
        assert metadata.assignment is assignment
        assert metadata.url == 'localhost:6066'
        assert metadata.changelog_distribution == {
            'localhost:6066': {'foo': [1]},
        }
        assert metadata.topic_groups == {'foo': 0}

    def test_roundtrip__serialization(self, *, metadata):
        restored = ClientMetadata.loads(metadata.dumps())
        assert isinstance(restored, ClientMetadata)
        assert isinstance(restored.assignment, ClientAssignment)
        assert restored == metadata
        assert restored.assignment.active_tps == {TP('foo', 0)}
        assert restored.assignment.standby_tps == {TP('foo', 1)}
        assert restored.topic_groups == {'foo': 0}

    def test_roundtrip__serialization_without_topic_groups(self, *,
                                                           assignment):
        metadata = ClientMetadata(
            assignment=assignment,
            url='localhost:6066',
            changelog_distribution={},
        )
        restored = ClientMetadata.loads(metadata.dumps())
        assert restored.topic_groups == {}
        assert restored.changelog_distribution == {}
