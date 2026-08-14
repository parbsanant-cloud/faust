import pytest
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from mode.utils.mocks import MagicMock, Mock
from yarl import URL


def cluster_metadata(topic_partitions):
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic = (
        lambda topic: set(range(topic_partitions.get(topic, 0))) or None)
    return cluster


def member_metadata(url, subscription, assignment=None, topic_groups=None,
                    changelog_distribution=None):
    metadata = ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution=changelog_distribution or {},
        topic_groups=topic_groups or {},
    )
    return ConsumerProtocolMemberMetadata(
        4, list(subscription), metadata.dumps())


def assignment_of(result, client):
    return ClientMetadata.loads(
        PartitionAssignor._decompress(result[client].user_data)).assignment


class test_PartitionAssignor:

    @pytest.fixture()
    def table_manager(self):
        return Mock(name='table_manager', changelog_topics=set(), data={})

    @pytest.fixture()
    def assignor(self, *, app, table_manager):
        app.conf.canonical_url = URL('http://foo:8080')
        assignor = PartitionAssignor(app, replicas=1)
        assignor._table_manager = table_manager
        return assignor

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_metadata(self, *, assignor):
        metadata = assignor.metadata({'foo', 'bar'})
        assert sorted(metadata.subscription) == ['bar', 'foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == 'http://foo:8080'

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}
        assert assignor.group_for_topic('foo') == 3
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

    def test_changelog_distribution_setter(self, *, assignor):
        assignor.changelog_distribution = {
            'http://foo:8080': {'ctopic': [0, 1]},
            'http://bar:8080': {'ctopic': [2]},
        }
        assert assignor._tps_url == {
            TP('ctopic', 0): 'http://foo:8080',
            TP('ctopic', 1): 'http://foo:8080',
            TP('ctopic', 2): 'http://bar:8080',
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://bar:8080': {'ctopic': [2]},
        }
        app.producer.key_partition.return_value = TP('ctopic', 2)
        assert assignor.key_store('ctopic', b'k') == URL('http://bar:8080')
        app.producer.key_partition.assert_called_once_with('ctopic', b'k')

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://foo:8080': {'ctopic': [0], 'other': [1]},
        }
        assert assignor.table_metadata('ctopic') == {
            'http://foo:8080': {'ctopic': [0]},
        }
        assert assignor.tables_metadata() == assignor.changelog_distribution

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [2]})
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('foo', 2)}

    def test_is_active__is_standby(self, *, assignor):
        assignor._active_tps = {TP('foo', 0)}
        assignor._standby_tps = {TP('foo', 1)}
        assert assignor.is_active(TP('foo', 0))
        assert not assignor.is_active(TP('foo', 1))
        assert assignor.is_standby(TP('foo', 1))
        assert not assignor.is_standby(TP('foo', 0))

    def test_compress_decompress(self, *, assignor):
        assert assignor._decompress(assignor._compress(b'foo' * 100)) == (
            b'foo' * 100)

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {'foo': [0], 'bar': [1]}, {'foo'}) == {'foo': [0]}

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo', 'bar'],
            'c3': ['baz'],
        }
        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)
        assert sorted(sorted(group) for group in groups) == [
            ['bar', 'foo'],
            ['baz'],
        ]

    def test_group_co_subscribed__no_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = cluster_metadata({'foo': 4, 'bar': 4, 'baz': 8})
        subscriptions = {'c1': ['foo', 'bar', 'baz']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert sorted(groups) == [4, 8]
        assert [sorted(g) for g in groups[4]] == [['bar', 'foo']]
        assert [sorted(g) for g in groups[8]] == [['baz']]

    def test_get_copartitioned_groups__ignores_missing_topic(
            self, *, assignor):
        cluster = cluster_metadata({'foo': 4})
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'c1': ['foo', 'missing']})
        assert [sorted(g) for g in groups[4]] == [['foo']]
        assert set(groups) == {4}

    def test_get_client_metadata(self, *, assignor):
        metadata = member_metadata('http://foo:8080', ['foo'])
        assert assignor._get_client_metadata(metadata).url == (
            'http://foo:8080')

    def test_update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'c1': Mock(url='http://foo:8080'),
            'c2': Mock(url='http://bar:8080'),
        })
        assert assignor._member_urls == {
            'c1': 'http://foo:8080',
            'c2': 'http://bar:8080',
        }

    def test_assign(self, *, assignor):
        cluster = cluster_metadata({'foo': 4, 'bar': 4})
        metadata = {
            'c1': member_metadata('http://foo:8080', ['foo', 'bar']),
            'c2': member_metadata('http://bar:8080', ['foo', 'bar']),
        }
        result = assignor.assign(cluster, metadata)

        assert set(result) == {'c1', 'c2'}
        actives = {}
        for client in result:
            assignment = assignment_of(result, client)
            assert sorted(assignment.actives) == ['bar', 'foo']
            # copartitioned topics are assigned the same partitions
            assert (sorted(assignment.actives['foo']) ==
                    sorted(assignment.actives['bar']))
            assert (sorted(assignment.standbys['foo']) ==
                    sorted(assignment.standbys['bar']))
            actives[client] = set(assignment.actives['foo'])
            # standbys are replicas of partitions active on other clients
            assert set(assignment.standbys['foo']).isdisjoint(actives[client])
        assert not actives['c1'] & actives['c2']
        assert actives['c1'] | actives['c2'] == {0, 1, 2, 3}

    def test_assign__protocol_assignment(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'bar'}
        cluster = cluster_metadata({'foo': 2, 'bar': 2})
        metadata = {
            'c1': member_metadata('http://foo:8080', ['foo', 'bar']),
            'c2': member_metadata('http://bar:8080', ['foo', 'bar']),
        }
        result = assignor.assign(cluster, metadata)

        for client in result:
            assignment = assignment_of(result, client)
            protocol_assignment = dict(result[client].assignment)
            assert (sorted(protocol_assignment['foo']) ==
                    sorted(assignment.actives['foo']))
            # changelog standbys are subscribed to via the protocol
            assert sorted(protocol_assignment['bar']) == sorted(
                assignment.actives['bar'] + assignment.standbys['bar'])
            assert result[client].assignment == sorted(
                result[client].assignment)

    def test_assign__topic_groups_and_changelog_distribution(
            self, *, assignor, table_manager):
        table_manager.changelog_topics = {'bar'}
        cluster = cluster_metadata({'foo': 2, 'bar': 4})
        metadata = {
            'c1': member_metadata('http://foo:8080', ['foo', 'bar']),
        }
        result = assignor.assign(cluster, metadata)

        client_metadata = ClientMetadata.loads(
            assignor._decompress(result['c1'].user_data))
        assert client_metadata.url == 'http://foo:8080'
        # groups are ordered by number of partitions
        assert client_metadata.topic_groups == {'foo': 0, 'bar': 1}
        assert client_metadata.changelog_distribution == {
            'http://foo:8080': {'bar': [0, 1, 2, 3]},
        }

    def test_assign__unsubscribed_client(self, *, assignor):
        cluster = cluster_metadata({'foo': 2, 'baz': 2})
        metadata = {
            'c1': member_metadata('http://foo:8080', ['foo']),
            'c2': member_metadata('http://bar:8080', ['baz']),
        }
        result = assignor.assign(cluster, metadata)

        assert set(assignment_of(result, 'c1').actives) == {'foo'}
        assert set(assignment_of(result, 'c2').actives) == {'baz'}

    def test_assign__sticky_for_existing_actives(self, *, assignor):
        cluster = cluster_metadata({'foo': 4})
        metadata = {
            'c1': member_metadata(
                'http://foo:8080', ['foo'],
                assignment=ClientAssignment(
                    actives={'foo': [0, 1]}, standbys={'foo': [2, 3]})),
            'c2': member_metadata(
                'http://bar:8080', ['foo'],
                assignment=ClientAssignment(
                    actives={'foo': [2, 3]}, standbys={'foo': [0, 1]})),
        }
        result = assignor.assign(cluster, metadata)

        assert sorted(assignment_of(result, 'c1').actives['foo']) == [0, 1]
        assert sorted(assignment_of(result, 'c2').actives['foo']) == [2, 3]

    def test_assign__sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        cluster = cluster_metadata({'foo': 2})
        metadata = {'c1': member_metadata('http://foo:8080', ['foo'])}
        assignor.assign(cluster, metadata)
        sensor_state = app.sensors.on_assignment_start.return_value
        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, sensor_state)
        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__sensors_on_error(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)
        with pytest.raises(Exception):
            assignor.assign(cluster_metadata({}), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)

    def test_assign__memory_error_is_reraised(self, *, assignor):
        assignor._perform_assignment = Mock(side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor.assign(cluster_metadata({}), {})

    def test_assign__traced(self, *, assignor, app):
        app.tracer = MagicMock(name='tracer')
        assignor._assign = Mock(name='_assign')
        cluster = cluster_metadata({'foo': 2})
        metadata = {'c1': member_metadata('http://foo:8080', ['foo'])}
        assert assignor.assign(
            cluster, metadata) is assignor._assign.return_value
        assignor._assign.assert_called_once_with(cluster, metadata)
        span = app.tracer.get_tracer.return_value.start_span.return_value
        span.set_tag.assert_any_call(
            'assignment', assignor._assign.return_value)

    def test_global_table_standby_assignments(
            self, *, assignor, table_manager):
        table = Mock(name='table', is_global=True)
        table._changelog_topic_name.return_value = 'ctopic'
        non_global = Mock(name='non_global', is_global=False)
        non_global._changelog_topic_name.return_value = 'other'
        table_manager.data = {'table': table, 'other': non_global}

        assignments = {
            'c1': ClientAssignment(
                actives={'ctopic': [0], 'other': [0]}, standbys={}),
            'c2': ClientAssignment(
                actives={'ctopic': [1], 'other': [1]}, standbys={}),
        }
        assignor._global_table_standby_assignments(
            assignments, {'ctopic': 3, 'other': 2})

        assert sorted(assignments['c1'].standbys['ctopic']) == [1, 2]
        assert sorted(assignments['c2'].standbys['ctopic']) == [0, 2]
        assert 'other' not in assignments['c1'].standbys

    def test_on_assignment(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'bar'}
        assignment = ClientAssignment(
            actives={'foo': [0], 'bar': [0]},
            standbys={'foo': [1], 'bar': [1]},
        )
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://foo:8080',
            changelog_distribution={'http://foo:8080': {'bar': [0]}},
            topic_groups={'foo': 0, 'bar': 0},
        )
        assignor.on_assignment(ConsumerProtocolMemberAssignment(
            4,
            sorted(assignment.kafka_protocol_assignment(table_manager)),
            assignor._compress(metadata.dumps()),
        ))

        assert assignor._assignment.actives == assignment.actives
        assert assignor._topic_groups == {'foo': 0, 'bar': 0}
        assert assignor.assigned_actives() == {TP('foo', 0), TP('bar', 0)}
        assert assignor.assigned_standbys() == {TP('foo', 1), TP('bar', 1)}
        assert assignor.is_active(TP('foo', 0))
        assert assignor.is_standby(TP('foo', 1))
        assert assignor._tps_url == {TP('bar', 0): 'http://foo:8080'}

    def test_on_assignment__mismatch(self, *, assignor, table_manager):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://foo:8080',
            changelog_distribution={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                4,
                [('foo', [0, 1])],
                assignor._compress(metadata.dumps()),
            ))

    def test_on_assignment__url_mismatch(self, *, assignor, table_manager):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://other:8080',
            changelog_distribution={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                4,
                sorted(assignment.kafka_protocol_assignment(table_manager)),
                assignor._compress(metadata.dumps()),
            ))

    def test_assign_then_on_assignment(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'bar'}
        cluster = cluster_metadata({'foo': 2, 'bar': 2})
        metadata = {'c1': member_metadata('http://foo:8080', ['foo', 'bar'])}
        result = assignor.assign(cluster, metadata)

        assignor.on_assignment(result['c1'])

        assert assignor.assigned_actives() == {
            TP('foo', 0), TP('foo', 1), TP('bar', 0), TP('bar', 1),
        }
        assert assignor.assigned_standbys() == set()
