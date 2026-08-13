import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from mode.utils.mocks import Mock

TP1 = TP('foo', 0)
TP2 = TP('foo', 1)


def new_metadata(assignor, url, subscription, assignment=None,
                 changelog_distribution=None, topic_groups=None):
    metadata = ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution=changelog_distribution or {},
        topic_groups=topic_groups or {},
    )
    return ConsumerProtocolMemberMetadata(
        assignor.version, list(subscription), metadata.dumps())


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_compress_decompress(self, *, assignor):
        payload = b'{"foo": 1}' * 100
        compressed = assignor._compress(payload)
        assert compressed != payload
        assert assignor._decompress(compressed) == payload

    def test_changelog_distribution_setter_updates_tps_url(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0, 1]},
            'http://b:6066': {'foo': [2], 'bar': [0]},
        }
        assert assignor._tps_url == {
            TP('foo', 0): 'http://a:6066',
            TP('foo', 1): 'http://a:6066',
            TP('foo', 2): 'http://b:6066',
            TP('bar', 0): 'http://b:6066',
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0]},
        }
        app.producer.key_partition.return_value = TP1
        assert str(assignor.key_store('foo', b'k')) == 'http://a:6066'
        app.producer.key_partition.assert_called_once_with('foo', b'k')

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0], 'bar': [1]},
            'http://b:6066': {'bar': [2]},
        }
        assert assignor.table_metadata('foo') == {
            'http://a:6066': {'foo': [0]},
            'http://b:6066': {},
        }
        assert assignor.tables_metadata() == assignor.changelog_distribution

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {'foo': [0], 'bar': [1]}, {'bar'}) == {'bar': [1]}

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'bar': [2]})
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('bar', 2)}

    def test_is_active_is_standby(self, *, assignor):
        assignor._active_tps = {TP1}
        assignor._standby_tps = {TP2}
        assert assignor.is_active(TP1)
        assert not assignor.is_active(TP2)
        assert assignor.is_standby(TP2)
        assert not assignor.is_standby(TP1)

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}
        assert assignor.group_for_topic('foo') == 3

    def test_metadata(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={})
        assignor._topic_groups = {'foo': 0}
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0]}}
        metadata = assignor.metadata({'foo'})
        assert list(metadata.subscription) == ['foo']
        client_metadata = assignor._get_client_metadata(metadata)
        assert client_metadata.assignment.actives == {'foo': [0]}
        assert client_metadata.url == str(assignor._url)
        assert client_metadata.topic_groups == {'foo': 0}
        assert client_metadata.changelog_distribution == {
            'http://a:6066': {'foo': [0]}}

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo', 'bar'],
            'client3': ['baz'],
        }
        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)
        assert sorted(groups, key=len) == [{'baz'}, {'foo', 'bar'}]

    def test_group_co_subscribed__no_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'client1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = Mock(name='cluster')
        cluster.partitions_for_topic.side_effect = lambda topic: {
            'foo': {0, 1, 2},
            'bar': {0, 1, 2},
            'baz': {0},
            'missing': None,
        }[topic]
        subscriptions = {
            'client1': ['foo', 'bar', 'baz', 'missing'],
        }
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz', 'missing'}, cluster, subscriptions)
        # topics are grouped by number of partitions, and topics with
        # no partitions (missing from the cluster) are ignored.
        assert set(groups) == {3, 1}
        assert list(groups[3]) == [{'foo', 'bar'}]
        assert list(groups[1]) == [{'baz'}]

    def test_update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'client1': ClientMetadata(
                assignment=ClientAssignment(actives={}, standbys={}),
                url='http://a:6066',
                changelog_distribution={}),
        })
        assert assignor._member_urls == {'client1': 'http://a:6066'}

    def test_get_changelog_distribution(self, *, assignor, app):
        app.tables = Mock(name='tables')
        app.tables.changelog_topics = {'foo-changelog'}
        assignor._table_manager = app.tables
        assignor._member_urls = {'client1': 'http://a:6066'}
        distribution = assignor._get_changelog_distribution({
            'client1': ClientAssignment(
                actives={'foo-changelog': [0], 'foo': [0]},
                standbys={'foo-changelog': [1]}),
        })
        # only changelog topic actives are part of the distribution
        assert distribution == {'http://a:6066': {'foo-changelog': [0]}}

    def test_global_table_standby_assignments(self, *, assignor):
        global_table = Mock(name='global_table')
        global_table.is_global = True
        global_table._changelog_topic_name.return_value = 'g-changelog'
        local_table = Mock(name='local_table')
        local_table.is_global = False
        local_table._changelog_topic_name.return_value = 'l-changelog'
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.data = {
            'g': global_table, 'l': local_table,
        }

        assignments = {
            'client1': ClientAssignment(
                actives={'g-changelog': [0], 'l-changelog': [0]},
                standbys={}),
            'client2': ClientAssignment(
                actives={'g-changelog': [1], 'l-changelog': [1]},
                standbys={}),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {'g-changelog': 2, 'l-changelog': 2})
        # every client is standby for all global changelog partitions
        # it is not already active for, and local tables are untouched.
        assert sorted(res['client1'].standbys['g-changelog']) == [1]
        assert sorted(res['client2'].standbys['g-changelog']) == [0]
        assert 'l-changelog' not in res['client1'].standbys
        assert 'l-changelog' not in res['client2'].standbys

    def test_on_assignment(self, *, assignor, app):
        app.tables = Mock(name='tables')
        app.tables.changelog_topics = set()
        assignor._table_manager = app.tables
        client_assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'bar': [0]})
        metadata = ClientMetadata(
            assignment=client_assignment,
            url=str(assignor._url),
            changelog_distribution={'http://a:6066': {'foo': [0]}},
            topic_groups={'foo': 0, 'bar': 1},
        )
        assignment = ConsumerProtocolMemberAssignment(
            assignor.version,
            [('foo', [0, 1])],
            assignor._compress(metadata.dumps()),
        )
        assignor.on_assignment(assignment)

        assert assignor._assignment.actives == {'foo': [0, 1]}
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('bar', 0)}
        assert assignor.is_active(TP('foo', 0))
        assert assignor.is_standby(TP('bar', 0))
        assert assignor._topic_groups == {'foo': 0, 'bar': 1}
        assert assignor._tps_url == {TP('foo', 0): 'http://a:6066'}

    def test_on_assignment__mismatch_raises(self, *, assignor, app):
        app.tables = Mock(name='tables')
        app.tables.changelog_topics = set()
        assignor._table_manager = app.tables
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0, 1]}, standbys={}),
            url=str(assignor._url),
            changelog_distribution={},
        )
        assignment = ConsumerProtocolMemberAssignment(
            assignor.version,
            [('foo', [0])],
            assignor._compress(metadata.dumps()),
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(assignment)

    def test_perform_assignment(self, *, assignor, app):
        app.tables = Mock(name='tables')
        app.tables.changelog_topics = {'bar'}
        app.tables.data = {}
        assignor._table_manager = app.tables
        cluster = Mock(name='cluster')
        cluster.partitions_for_topic.side_effect = lambda topic: {
            'foo': {0, 1},
            'bar': {0, 1},
        }[topic]
        member_metadata = {
            'client1': new_metadata(assignor, 'http://a:6066', ['foo', 'bar']),
            'client2': new_metadata(assignor, 'http://b:6066', ['foo', 'bar']),
        }
        assignments = assignor._perform_assignment(cluster, member_metadata)
        assert set(assignments) == {'client1', 'client2'}

        actives = {}
        for client, assignment in assignments.items():
            metadata = ClientMetadata.loads(
                assignor._decompress(assignment.user_data))
            assert metadata.url == assignor._member_urls[client]
            # copartitioned topics are in the same group
            assert metadata.topic_groups == {'foo': 0, 'bar': 0}
            assert sorted(
                metadata.assignment.kafka_protocol_assignment(
                    app.tables)) == sorted(assignment.assignment)
            for topic, partitions in metadata.assignment.actives.items():
                for partition in partitions:
                    assert TP(topic, partition) not in actives
                    actives[TP(topic, partition)] = client
        assert set(actives) == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0), TP('bar', 1)}
        # the assignment is balanced between the two clients
        assert len(set(actives.values())) == 2

    def test_assign__uses_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        app.tracer = None
        assignor._perform_assignment = Mock(name='_perform_assignment')
        cluster = Mock(name='cluster')
        ret = assignor.assign(cluster, {})
        assert ret is assignor._perform_assignment.return_value
        assignor._perform_assignment.assert_called_once_with(cluster, {})
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)

    def test_assign__error_notifies_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        app.tracer = None
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=exc)
        with pytest.raises(UnboundLocalError):
            assignor.assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)

    def test_assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        app.tracer = None
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor.assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_not_called()
