import zlib
from collections import Counter

import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from mode.utils.mocks import MagicMock, Mock
from yarl import URL

VERSION = 4


def client_metadata(url, assignment=None, changelog_distribution=None,
                    topic_groups=None):
    return ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution=changelog_distribution or {},
        topic_groups=topic_groups if topic_groups is not None else {},
    )


def member_metadata(url, subscription, assignment=None):
    return ConsumerProtocolMemberMetadata(
        VERSION,
        list(subscription),
        client_metadata(url, assignment=assignment).dumps(),
    )


def mock_cluster(partitions_by_topic):
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic.side_effect = (
        lambda topic: set(range(partitions_by_topic[topic]))
        if topic in partitions_by_topic else None
    )
    return cluster


def decode(assignment):
    return ClientMetadata.loads(zlib.decompress(assignment.user_data))


def assert_valid(assignments, partitions_by_topic, replicas=0):
    """Assert core assignment invariants for a decoded assignment map."""
    for topic, num_partitions in partitions_by_topic.items():
        all_partitions = set(range(num_partitions))
        actives = Counter(
            partition
            for metadata in assignments.values()
            for partition in metadata.assignment.actives.get(topic, [])
        )
        assert set(actives) == all_partitions, f'{topic} missing actives'
        assert all(count == 1 for count in actives.values()), (
            f'{topic} partition assigned to multiple actives')
        standbys = Counter(
            partition
            for metadata in assignments.values()
            for partition in metadata.assignment.standbys.get(topic, [])
        )
        assert all(count <= replicas for count in standbys.values())
    for metadata in assignments.values():
        assert metadata.assignment.active_tps.isdisjoint(
            metadata.assignment.standby_tps), (
                'standby colocated with its own active')


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    def test_constructor(self, *, assignor, app):
        assert assignor.app is app
        assert assignor._table_manager is app.tables
        assert assignor._assignment == ClientAssignment(
            actives={}, standbys={})
        assert assignor.changelog_distribution == {}
        assert assignor.replicas == 0
        assert assignor.name == 'faust'
        assert assignor.version == VERSION

    def test_changelog_distribution_setter_updates_tps_url(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0, 1]},
            'http://b:6066': {'foo': [2]},
        }
        assert assignor._tps_url == {
            TP('foo', 0): 'http://a:6066',
            TP('foo', 1): 'http://a:6066',
            TP('foo', 2): 'http://b:6066',
        }

    def test_metadata(self, *, assignor, app):
        assignor._topic_groups = {'foo': 0}
        metadata = assignor.metadata({'foo', 'bar'})
        assert metadata.version == VERSION
        assert sorted(metadata.subscription) == ['bar', 'foo']
        decoded = ClientMetadata.loads(metadata.user_data)
        assert decoded.url == str(app.conf.canonical_url)
        assert decoded.topic_groups == {'foo': 0}
        assert decoded.assignment == assignor._assignment

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}
        assert assignor.group_for_topic('foo') == 3
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

    def test_compress_decompress(self, *, assignor):
        assert assignor._decompress(assignor._compress(b'foo' * 100)) == (
            b'foo' * 100)

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {'foo': [0], 'bar': [1]}, {'foo'}) == {'foo': [0]}

    def test_on_assignment(self, *, assignor, app):
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [2]})
        changelog_distribution = {
            str(app.conf.canonical_url): {'foo': [0, 1]},
        }
        metadata = client_metadata(
            str(app.conf.canonical_url),
            assignment=assignment,
            changelog_distribution=changelog_distribution,
            topic_groups={'foo': 0},
        )
        member_assignment = ConsumerProtocolMemberAssignment(
            VERSION,
            [('foo', [0, 1])],
            assignor._compress(metadata.dumps()),
        )

        assignor.on_assignment(member_assignment)

        assert assignor._assignment == assignment
        assert assignor._topic_groups == {'foo': 0}
        assert assignor._active_tps == {TP('foo', 0), TP('foo', 1)}
        assert assignor._standby_tps == {TP('foo', 2)}
        assert assignor.changelog_distribution == changelog_distribution
        assert assignor.is_active(TP('foo', 0))
        assert not assignor.is_active(TP('foo', 2))
        assert assignor.is_standby(TP('foo', 2))
        assert not assignor.is_standby(TP('foo', 0))

    def test_on_assignment__includes_changelog_standbys(self, *, assignor,
                                                        app):
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.changelog_topics = {'changelog'}
        assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'changelog': [1]})
        metadata = client_metadata(
            str(app.conf.canonical_url), assignment=assignment)
        member_assignment = ConsumerProtocolMemberAssignment(
            VERSION,
            [('changelog', [1]), ('foo', [0])],
            assignor._compress(metadata.dumps()),
        )
        assignor.on_assignment(member_assignment)
        assert assignor._standby_tps == {TP('changelog', 1)}

    def test_on_assignment__mismatching_assignment(self, *, assignor, app):
        metadata = client_metadata(
            str(app.conf.canonical_url),
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
        )
        member_assignment = ConsumerProtocolMemberAssignment(
            VERSION,
            [('foo', [0, 1])],
            assignor._compress(metadata.dumps()),
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(member_assignment)

    def test_on_assignment__mismatching_url(self, *, assignor):
        metadata = client_metadata(
            'http://someotherhost:6066',
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
        )
        member_assignment = ConsumerProtocolMemberAssignment(
            VERSION,
            [('foo', [0])],
            assignor._compress(metadata.dumps()),
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(member_assignment)

    def test_metadata_on_assignment_roundtrip(self, *, assignor, app):
        """metadata() output must be loadable by _get_client_metadata."""
        assignor._assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={})
        metadata = assignor.metadata({'foo'})
        client = assignor._get_client_metadata(metadata)
        assert client.assignment == assignor._assignment
        assert client.url == str(app.conf.canonical_url)

    def test_update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'client1': client_metadata('http://a:6066'),
            'client2': client_metadata('http://b:6066'),
        })
        assert assignor._member_urls == {
            'client1': 'http://a:6066',
            'client2': 'http://b:6066',
        }

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo', 'bar'],
            'client3': ['baz'],
        }
        groups = list(assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions))
        assert {frozenset(group) for group in groups} == {
            frozenset({'foo', 'bar'}),
            frozenset({'baz'}),
        }

    def test_group_co_subscribed__topic_without_clients(self, *, assignor):
        with pytest.raises(AssertionError):
            list(assignor._group_co_subscribed(
                {'foo'}, {'client1': ['bar']}))

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = mock_cluster({'foo': 3, 'bar': 3, 'baz': 6})
        subscriptions = {
            'client1': ['foo', 'bar', 'baz'],
            'client2': ['foo', 'bar', 'baz'],
        }
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert {
            num_partitions: {frozenset(topics) for topics in topic_groups}
            for num_partitions, topic_groups in groups.items()
        } == {
            3: {frozenset({'foo', 'bar'})},
            6: {frozenset({'baz'})},
        }

    def test_get_copartitioned_groups__same_partitions_diff_subscription(
            self, *, assignor):
        cluster = mock_cluster({'foo': 3, 'bar': 3})
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo'],
        }
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)
        assert {frozenset(topics) for topics in groups[3]} == {
            frozenset({'foo'}),
            frozenset({'bar'}),
        }

    def test_get_copartitioned_groups__missing_topic_ignored(self, *,
                                                             assignor):
        cluster = mock_cluster({'foo': 3})
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'client1': ['foo', 'missing']})
        assert {frozenset(t) for t in groups[3]} == {frozenset({'foo'})}
        assert len(groups) == 1

    def test_assign__single_client(self, *, assignor):
        cluster = mock_cluster({'foo': 3})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 3})
        assert set(assignments['client1'].assignment.actives['foo']) == {
            0, 1, 2}
        assert assignments['client1'].url == 'http://a:6066'
        assert assignments['client1'].topic_groups == {'foo': 0}

    def test_assign__balances_across_clients(self, *, assignor):
        cluster = mock_cluster({'foo': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 4})
        assert all(
            len(metadata.assignment.actives['foo']) == 2
            for metadata in assignments.values()
        )

    def test_assign__copartitioned_topics_colocated(self, *, assignor):
        cluster = mock_cluster({'foo': 4, 'bar': 4, 'baz': 2})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo', 'bar', 'baz']),
            'client2': member_metadata('http://b:6066', ['foo', 'bar', 'baz']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 4, 'bar': 4, 'baz': 2})
        for client_metadata_ in assignments.values():
            actives = client_metadata_.assignment.actives
            assert set(actives['foo']) == set(actives['bar'])
        # copartitioned topics share a group id, baz has its own
        groups = assignments['client1'].topic_groups
        assert groups['foo'] == groups['bar']
        assert groups['baz'] != groups['foo']

    def test_assign__standbys_not_colocated_with_actives(self, *, app):
        assignor = PartitionAssignor(app, replicas=1)
        cluster = mock_cluster({'foo': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 4}, replicas=1)
        for client_metadata_ in assignments.values():
            actives = set(client_metadata_.assignment.actives['foo'])
            standbys = set(client_metadata_.assignment.standbys['foo'])
            assert actives.isdisjoint(standbys)
            assert len(standbys) == 2

    def test_assign__replicas_capped_by_client_count(self, *, app):
        assignor = PartitionAssignor(app, replicas=3)
        cluster = mock_cluster({'foo': 2})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        # only 1 replica possible with 2 clients
        assert_valid(assignments, {'foo': 2}, replicas=1)

    def test_assign__partial_subscriptions(self, *, assignor):
        cluster = mock_cluster({'foo': 2, 'bar': 2})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo', 'bar']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 2, 'bar': 2})
        # only client1 subscribes to bar, so it must own all bar partitions
        assert set(assignments['client1'].assignment.actives['bar']) == {0, 1}
        assert 'bar' not in assignments['client2'].assignment.actives

    def test_assign__is_sticky_across_rebalance(self, *, assignor):
        cluster = mock_cluster({'foo': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        first = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        # rebalance again, this time reporting the previous assignment
        metadata = {
            client: member_metadata(
                first[client].url, ['foo'], first[client].assignment)
            for client in first
        }
        second = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(second, {'foo': 4})
        for client in first:
            assert set(second[client].assignment.actives['foo']) == set(
                first[client].assignment.actives['foo'])

    def test_assign__sticky_when_client_added(self, *, assignor):
        cluster = mock_cluster({'foo': 6})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        first = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        metadata = {
            client: member_metadata(
                first[client].url, ['foo'], first[client].assignment)
            for client in first
        }
        metadata['client3'] = member_metadata('http://c:6066', ['foo'])
        second = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(second, {'foo': 6})
        # partitions kept by old clients must be ones they already had
        for client in first:
            assert set(second[client].assignment.actives['foo']).issubset(
                set(first[client].assignment.actives['foo']))
        assert second['client3'].assignment.actives['foo']

    def test_assign__client_removed_reassigns_partitions(self, *, assignor):
        cluster = mock_cluster({'foo': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo']),
            'client2': member_metadata('http://b:6066', ['foo']),
        }
        first = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        metadata = {
            'client1': member_metadata(
                'http://a:6066', ['foo'], first['client1'].assignment),
        }
        second = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(second, {'foo': 4})
        assert set(second['client1'].assignment.actives['foo']) == {0, 1, 2, 3}

    def test_assign__changelog_distribution(self, *, assignor):
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.changelog_topics = {'changelog'}
        assignor._table_manager.data = {}
        cluster = mock_cluster({'foo': 2, 'changelog': 2})
        metadata = {
            'client1': member_metadata(
                'http://a:6066', ['foo', 'changelog']),
            'client2': member_metadata(
                'http://b:6066', ['foo', 'changelog']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        distribution = assignments['client1'].changelog_distribution
        assert set(distribution) == {'http://a:6066', 'http://b:6066'}
        # only changelog topics are in the distribution
        assert all(
            set(topics) <= {'changelog'}
            for topics in distribution.values()
        )
        assigned = {
            partition
            for topics in distribution.values()
            for partition in topics['changelog']
        }
        assert assigned == {0, 1}
        # both members see the same distribution
        assert assignments['client2'].changelog_distribution == distribution

    def test_assign__global_table_standbys(self, *, assignor):
        table = Mock(name='table')
        table.is_global = True
        table._changelog_topic_name.return_value = 'changelog'
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.changelog_topics = {'changelog'}
        assignor._table_manager.data = {'table': table}
        cluster = mock_cluster({'changelog': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['changelog']),
            'client2': member_metadata('http://b:6066', ['changelog']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        for client_metadata_ in assignments.values():
            actives = set(client_metadata_.assignment.actives['changelog'])
            standbys = set(client_metadata_.assignment.standbys['changelog'])
            # every member has access to all partitions of a global table
            assert actives | standbys == {0, 1, 2, 3}
            assert actives.isdisjoint(standbys)

    def test_assign__non_global_table_has_no_extra_standbys(self, *, assignor):
        table = Mock(name='table')
        table.is_global = False
        table._changelog_topic_name.return_value = 'changelog'
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.changelog_topics = {'changelog'}
        assignor._table_manager.data = {'table': table}
        cluster = mock_cluster({'changelog': 4})
        metadata = {
            'client1': member_metadata('http://a:6066', ['changelog']),
            'client2': member_metadata('http://b:6066', ['changelog']),
        }
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert all(
            not set(m.assignment.standbys['changelog'])
            for m in assignments.values()
        )

    def test_assign__kafka_protocol_assignment_is_sorted(self, *, assignor):
        cluster = mock_cluster({'foo': 2, 'bar': 2})
        metadata = {
            'client1': member_metadata('http://a:6066', ['foo', 'bar']),
        }
        assignment = assignor.assign(cluster, metadata)['client1']
        assert assignment.assignment == sorted(assignment.assignment)
        assert assignment.version == VERSION

    def test_assign__uses_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        cluster = mock_cluster({'foo': 1})
        metadata = {'client1': member_metadata('http://a:6066', ['foo'])}
        assignor.assign(cluster, metadata)
        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start())
        app.sensors.on_assignment_error.assert_not_called()

    @pytest.mark.xfail(
        raises=UnboundLocalError, strict=True,
        reason='BUG: PartitionAssignor._assign swallows the exception and '
               'then returns the unbound `assignment` local, raising '
               'UnboundLocalError instead of the original error.')
    def test_assign__error_is_reported_to_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)
        with pytest.raises(KeyError):
            assignor.assign(mock_cluster({}), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start(), exc)

    def test_assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor.assign(mock_cluster({}), {})
        app.sensors.on_assignment_error.assert_not_called()
        app.sensors.on_assignment_completed.assert_not_called()

    def test_assign__traced_when_tracer_set(self, *, assignor, app):
        app.tracer = MagicMock(name='tracer')
        cluster = mock_cluster({'foo': 2})
        metadata = {'client1': member_metadata('http://a:6066', ['foo'])}
        assignments = {
            client: decode(assignment)
            for client, assignment in assignor.assign(
                cluster, metadata).items()
        }
        assert_valid(assignments, {'foo': 2})
        span = app.tracer.get_tracer('_faust').start_span()
        span.set_tag.assert_called()

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'bar': [3]})
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('bar', 3)}

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0], 'bar': [1]},
            'http://b:6066': {'foo': [2]},
        }
        assert assignor.table_metadata('foo') == {
            'http://a:6066': {'foo': [0]},
            'http://b:6066': {'foo': [2]},
        }
        assert assignor.table_metadata('missing') == {
            'http://a:6066': {},
            'http://b:6066': {},
        }

    def test_tables_metadata(self, *, assignor):
        distribution = {'http://a:6066': {'foo': [0]}}
        assignor.changelog_distribution = distribution
        assert assignor.tables_metadata() == distribution

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0, 1]}}
        app.producer.key_partition.return_value = TP('foo', 1)
        assert assignor.key_store('foo', b'k') == URL('http://a:6066')
        app.producer.key_partition.assert_called_once_with('foo', b'k')

    def test_key_store__unknown_partition(self, *, assignor, app):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0]}}
        app.producer.key_partition.return_value = TP('foo', 99)
        with pytest.raises(KeyError):
            assignor.key_store('foo', b'k')
