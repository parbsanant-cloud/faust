from collections import Counter

import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from mode.utils.mocks import Mock
from yarl import URL

VERSION = 4


def new_cluster(partitions_by_topic):
    def partitions_for_topic(topic):
        num_partitions = partitions_by_topic.get(topic)
        if num_partitions is None:
            return None
        return set(range(num_partitions))
    return Mock(
        name='cluster',
        partitions_for_topic=Mock(side_effect=partitions_for_topic),
    )


def new_member_metadata(subscription, url, actives=None, standbys=None):
    metadata = ClientMetadata(
        assignment=ClientAssignment(
            actives=actives if actives is not None else {},
            standbys=standbys if standbys is not None else {},
        ),
        url=url,
        changelog_distribution={},
    )
    return ConsumerProtocolMemberMetadata(
        VERSION, list(subscription), metadata.dumps())


def client_assignments(assignor, assignment):
    return {
        client: ClientMetadata.loads(
            assignor._decompress(member_assignment.user_data)).assignment
        for client, member_assignment in assignment.items()
    }


class test_PartitionAssignor:

    @pytest.fixture
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == VERSION

    def test_metadata(self, *, assignor, app):
        metadata = assignor.metadata({'foo', 'bar'})
        assert sorted(metadata.subscription) == ['bar', 'foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(app.conf.canonical_url)
        assert client_metadata.assignment == ClientAssignment(
            actives={}, standbys={})
        assert client_metadata.changelog_distribution == {}

    def test_changelog_distribution_updates_tps_url(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'changelog': [0, 1]},
            'http://b:6066': {'changelog': [2]},
        }
        assert assignor.changelog_distribution == {
            'http://a:6066': {'changelog': [0, 1]},
            'http://b:6066': {'changelog': [2]},
        }
        assert assignor._tps_url == {
            TP('changelog', 0): 'http://a:6066',
            TP('changelog', 1): 'http://a:6066',
            TP('changelog', 2): 'http://b:6066',
        }
        assert assignor.tables_metadata() == assignor.changelog_distribution

    def test_table_metadata_filters_by_topic(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'changelog': [0], 'other': [1]},
            'http://b:6066': {'other': [2]},
        }
        assert assignor.table_metadata('changelog') == {
            'http://a:6066': {'changelog': [0]},
            'http://b:6066': {},
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://a:6066': {'changelog': [3]},
        }
        app.producer.key_partition = Mock(
            return_value=TP('changelog', 3))
        assert assignor.key_store('changelog', b'k') == URL('http://a:6066')

    def test_topics_filtered(self, *, assignor):
        assignment = {'foo': [0, 1], 'bar': [2]}
        assert assignor._topics_filtered(assignment, {'foo'}) == {
            'foo': [0, 1]}
        assert assignor._topics_filtered(assignment, set()) == {}
        assert assignor._topics_filtered(assignment, {'foo', 'bar'}) == (
            assignment)

    def test_compress_decompress(self, *, assignor):
        assert assignor._decompress(assignor._compress(b'foo' * 100)) == (
            b'foo' * 100)

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 1}
        assert assignor.group_for_topic('foo') == 1
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 8})
        subscriptions = {
            'c1': ['foo', 'bar', 'baz'],
            'c2': ['foo', 'bar', 'baz'],
        }
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert [set(g) for g in groups[4]] == [{'foo', 'bar'}]
        assert [set(g) for g in groups[8]] == [{'baz'}]

    def test_get_copartitioned_groups_different_subscribers(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4})
        subscriptions = {'c1': ['foo', 'bar'], 'c2': ['foo']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)
        # topics with the same partition count but different subscribers
        # are not copartitioned
        assert sorted(sorted(g) for g in groups[4]) == [['bar'], ['foo']]

    def test_get_copartitioned_groups_ignores_unknown_topic(self, *, assignor):
        cluster = new_cluster({'foo': 4})
        subscriptions = {'c1': ['foo', 'missing']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, subscriptions)
        assert [set(g) for g in groups[4]] == [{'foo'}]
        assert set(groups) == {4}

    def test_group_co_subscribed_requires_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test_assign_every_partition_has_exactly_one_active(self, *, assignor):
        cluster = new_cluster({'foo': 4})
        member_metadata = {
            'c1': new_member_metadata(['foo'], 'http://a:6066'),
            'c2': new_member_metadata(['foo'], 'http://b:6066'),
        }
        assignment = assignor.assign(cluster, member_metadata)
        assignments = client_assignments(assignor, assignment)

        actives = Counter(
            partition
            for assgn in assignments.values()
            for partition in assgn.actives['foo']
        )
        assert set(actives) == {0, 1, 2, 3}
        assert all(count == 1 for count in actives.values())
        assert all(not assgn.standbys['foo']
                   for assgn in assignments.values())
        assert len(assignments['c1'].actives['foo']) == 2
        assert len(assignments['c2'].actives['foo']) == 2

    def test_assign_with_replicas_adds_standbys(self, *, app):
        assignor = PartitionAssignor(app, replicas=1)
        cluster = new_cluster({'foo': 4})
        member_metadata = {
            'c1': new_member_metadata(['foo'], 'http://a:6066'),
            'c2': new_member_metadata(['foo'], 'http://b:6066'),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        standbys = Counter(
            partition
            for assgn in assignments.values()
            for partition in assgn.standbys['foo']
        )
        assert set(standbys) == {0, 1, 2, 3}
        assert all(count == 1 for count in standbys.values())
        for assgn in assignments.values():
            assert set(assgn.actives['foo']).isdisjoint(assgn.standbys['foo'])

    def test_assign_copartitions_topics_with_same_partition_count(
            self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 2})
        member_metadata = {
            'c1': new_member_metadata(['foo', 'bar', 'baz'], 'http://a:6066'),
            'c2': new_member_metadata(['foo', 'bar', 'baz'], 'http://b:6066'),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        for assgn in assignments.values():
            assert sorted(assgn.actives['foo']) == sorted(assgn.actives['bar'])
        baz_actives = Counter(
            partition
            for assgn in assignments.values()
            for partition in assgn.actives['baz']
        )
        assert set(baz_actives) == {0, 1}

    def test_assign_ignores_topic_with_unknown_partitions(self, *, assignor):
        cluster = new_cluster({'foo': 2})
        member_metadata = {
            'c1': new_member_metadata(['foo', 'missing'], 'http://a:6066'),
        }
        assignment = assignor.assign(cluster, member_metadata)
        assignments = client_assignments(assignor, assignment)
        assert set(assignments['c1'].actives) == {'foo'}
        assert sorted(assignments['c1'].actives['foo']) == [0, 1]
        assert dict(
            ClientMetadata.loads(
                assignor._decompress(assignment['c1'].user_data),
            ).topic_groups) == {'foo': 0}

    def test_assign_only_clients_subscribed_to_topic(self, *, assignor):
        cluster = new_cluster({'foo': 2, 'bar': 2})
        member_metadata = {
            'c1': new_member_metadata(['foo', 'bar'], 'http://a:6066'),
            'c2': new_member_metadata(['bar'], 'http://b:6066'),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        assert set(assignments['c1'].actives) == {'foo', 'bar'}
        assert sorted(assignments['c1'].actives['foo']) == [0, 1]
        assert set(assignments['c2'].actives) == {'bar'}

    def test_assign_is_sticky(self, *, assignor):
        cluster = new_cluster({'foo': 4})
        member_metadata = {
            'c1': new_member_metadata(
                ['foo'], 'http://a:6066', actives={'foo': [0, 1]}),
            'c2': new_member_metadata(
                ['foo'], 'http://b:6066', actives={'foo': [2, 3]}),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        assert sorted(assignments['c1'].actives['foo']) == [0, 1]
        assert sorted(assignments['c2'].actives['foo']) == [2, 3]

    def test_assign_changelog_distribution(self, *, assignor, app):
        assignor._table_manager = Mock(
            changelog_topics={'changelog'}, data={})
        cluster = new_cluster({'changelog': 2})
        member_metadata = {
            'c1': new_member_metadata(['changelog'], 'http://a:6066'),
        }
        assignment = assignor.assign(cluster, member_metadata)
        metadata = ClientMetadata.loads(
            assignor._decompress(assignment['c1'].user_data))
        assert metadata.changelog_distribution == {
            'http://a:6066': {'changelog': [0, 1]},
        }
        assert sorted(assignment['c1'].assignment) == [('changelog', [0, 1])]

    def test_assign_global_table_standbys(self, *, assignor, app):
        table = Mock(name='table', is_global=True)
        table._changelog_topic_name.return_value = 'changelog'
        local_table = Mock(name='local_table', is_global=False)
        assignor._table_manager = Mock(
            changelog_topics={'changelog'},
            data={'table': table, 'local': local_table})
        cluster = new_cluster({'changelog': 3})
        member_metadata = {
            'c1': new_member_metadata(['changelog'], 'http://a:6066'),
            'c2': new_member_metadata(['changelog'], 'http://b:6066'),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        for assgn in assignments.values():
            # all partitions covered, either as active or standby
            assert set(assgn.actives['changelog']).union(
                assgn.standbys['changelog']) == {0, 1, 2}
            assert set(assgn.actives['changelog']).isdisjoint(
                assgn.standbys['changelog'])

    def test_assign_and_on_assignment_round_trip(self, *, assignor, app):
        cluster = new_cluster({'foo': 4})
        url = str(app.conf.canonical_url)
        member_metadata = {
            'c1': new_member_metadata(['foo'], url),
            'c2': new_member_metadata(['foo'], url),
        }
        assignment = assignor.assign(cluster, member_metadata)
        assignor.on_assignment(assignment['c1'])

        expected = client_assignments(assignor, assignment)['c1']
        assert assignor.assigned_actives() == expected.active_tps
        assert assignor.assigned_standbys() == expected.standby_tps
        assert assignor._topic_groups == {'foo': 0}
        assert assignor.group_for_topic('foo') == 0
        for tp in expected.active_tps:
            assert assignor.is_active(tp)
            assert not assignor.is_standby(tp)
        assert not assignor.is_active(TP('foo', 303))
        assert not assignor.is_standby(TP('foo', 303))

    def test_on_assignment_mismatched_assignment(self, *, assignor, app):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url=str(app.conf.canonical_url),
            changelog_distribution={},
        )
        assignment = ConsumerProtocolMemberAssignment(
            VERSION, [('foo', [1])], assignor._compress(metadata.dumps()))
        with pytest.raises(AssertionError):
            assignor.on_assignment(assignment)

    def test_on_assignment_mismatched_url(self, *, assignor):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url='http://someone-else:6066',
            changelog_distribution={},
        )
        assignment = ConsumerProtocolMemberAssignment(
            VERSION, [('foo', [0])], assignor._compress(metadata.dumps()))
        with pytest.raises(AssertionError):
            assignor.on_assignment(assignment)

    def test_assign_traced_when_tracer_set(self, *, assignor, app):
        span = Mock(name='span')
        span.__enter__ = Mock(return_value=span)
        span.__exit__ = Mock(return_value=None)
        app.tracer = Mock(name='tracer')
        app.tracer.get_tracer.return_value.start_span.return_value = span
        cluster = new_cluster({'foo': 2})
        member_metadata = {
            'c1': new_member_metadata(['foo'], 'http://a:6066'),
        }
        assignments = client_assignments(
            assignor, assignor.assign(cluster, member_metadata))
        assert sorted(assignments['c1'].actives['foo']) == [0, 1]

    # BUG: PartitionAssignor._assign returns the local variable `assignment`
    # even when _perform_assignment raised, so instead of propagating (or
    # returning something meaningful) the assignor crashes with
    # UnboundLocalError after notifying sensors of the error.
    @pytest.mark.xfail(raises=UnboundLocalError, strict=True,
                       reason='faust bug: assignment unbound on error')
    def test_assign_error_does_not_crash_with_unbound_local(self, *, assignor):
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)
        assert assignor.assign(new_cluster({}), {}) is None

    def test_assign_memory_error_propagates(self, *, assignor):
        assignor._perform_assignment = Mock(side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor.assign(new_cluster({}), {})
