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


def new_cluster(**topic_partitions):
    cluster = Mock(name='cluster')

    def partitions_for_topic(topic):
        num_partitions = topic_partitions.get(topic)
        if num_partitions is None:
            return None
        return set(range(num_partitions))

    cluster.partitions_for_topic = partitions_for_topic
    return cluster


def member_metadata(assignor, url, subscription, assignment=None,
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
    def table_manager(self, *, app):
        table_manager = app.tables = Mock(name='table_manager')
        table_manager.changelog_topics = set()
        table_manager.data = {}
        return table_manager

    @pytest.fixture()
    def assignor(self, *, app, table_manager):
        return PartitionAssignor(app, replicas=0)

    def test_constructor(self, *, assignor, app, table_manager):
        assert assignor.app is app
        assert assignor._table_manager is table_manager
        assert assignor._assignment.actives == {}
        assert assignor._assignment.standbys == {}
        assert assignor.name == 'faust'

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}
        assert assignor.group_for_topic('foo') == 3

    def test_changelog_distribution__updates_tps_url(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0, 1]},
            'http://b:6066': {'foo': [2]},
        }
        assert assignor._tps_url == {
            TP('foo', 0): 'http://a:6066',
            TP('foo', 1): 'http://a:6066',
            TP('foo', 2): 'http://b:6066',
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [3]}}
        app.producer.key_partition.return_value = TP('foo', 3)
        assert assignor.key_store('foo', b'k') == URL('http://a:6066')
        app.producer.key_partition.assert_called_once_with('foo', b'k')

    def test_compress_decompress(self, *, assignor):
        payload = b'{"foo": 1}' * 100
        compressed = assignor._compress(payload)
        assert compressed != payload
        assert assignor._decompress(compressed) == payload

    def test_metadata(self, *, assignor):
        metadata = assignor.metadata({'foo', 'bar'})
        assert sorted(metadata.subscription) == ['bar', 'foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(assignor._url)

    def test_on_assignment(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'changelog'}
        assignment = ClientAssignment(
            actives={'foo': [0, 1]},
            standbys={'changelog': [2]},
        )
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(assignor._url),
            changelog_distribution={str(assignor._url): {'changelog': [2]}},
            topic_groups={'foo': 0, 'changelog': 1},
        )
        assignor.on_assignment(ConsumerProtocolMemberAssignment(
            assignor.version,
            sorted(assignment.kafka_protocol_assignment(table_manager)),
            assignor._compress(metadata.dumps()),
        ))

        assert assignor._assignment.actives == {'foo': [0, 1]}
        assert assignor._topic_groups == {'foo': 0, 'changelog': 1}
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('changelog', 2)}
        assert assignor.is_active(TP('foo', 0))
        assert not assignor.is_active(TP('changelog', 2))
        assert assignor.is_standby(TP('changelog', 2))
        assert not assignor.is_standby(TP('foo', 0))
        assert assignor._tps_url == {TP('changelog', 2): str(assignor._url)}

    def test_on_assignment__mismatching_assignment(
            self, *, assignor, table_manager):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url=str(assignor._url),
            changelog_distribution={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version,
                [('foo', [0, 1])],
                assignor._compress(metadata.dumps()),
            ))

    def test_on_assignment__mismatching_url(self, *, assignor, table_manager):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://other:6066',
            changelog_distribution={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version,
                sorted(assignment.kafka_protocol_assignment(table_manager)),
                assignor._compress(metadata.dumps()),
            ))

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo', 'bar'],
            'c3': ['baz'],
        }
        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)
        assert sorted(groups, key=len) == [{'baz'}, {'foo', 'bar'}]

    def test_group_co_subscribed__topic_without_clients(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = new_cluster(foo=3, bar=3, baz=1)
        subscriptions = {'c1': ['foo', 'bar', 'baz']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert {
            num_partitions: [set(g) for g in topic_groups]
            for num_partitions, topic_groups in groups.items()
        } == {
            3: [{'foo', 'bar'}],
            1: [{'baz'}],
        }

    def test_get_copartitioned_groups__ignores_missing_topics(
            self, *, assignor):
        cluster = new_cluster(foo=3)
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'c1': ['foo', 'missing']})
        assert [set(g) for g in groups[3]] == [{'foo'}]
        assert len(groups) == 1

    def test_get_copartitioned_groups__not_copartitioned_when_not_cosubscribed(
            self, *, assignor):
        cluster = new_cluster(foo=3, bar=3)
        subscriptions = {'c1': ['foo'], 'c2': ['foo', 'bar']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)
        assert sorted(
            (sorted(g) for g in groups[3])) == [['bar'], ['foo']]

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {'foo': [0], 'bar': [1]}, {'bar'}) == {'bar': [1]}

    def test_get_changelog_distribution(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'changelog'}
        assignor._member_urls = {'c1': 'http://a:6066'}
        assignments = {
            'c1': ClientAssignment(
                actives={'changelog': [0], 'foo': [0]},
                standbys={'changelog': [1]},
            ),
        }
        assert assignor._get_changelog_distribution(assignments) == {
            'http://a:6066': {'changelog': [0]},
        }

    def test_global_table_standby_assignments(self, *, assignor,
                                              table_manager):
        table = Mock(name='table')
        table.is_global = True
        table._changelog_topic_name.return_value = 'changelog'
        local_table = Mock(name='local_table')
        local_table.is_global = False
        local_table._changelog_topic_name.return_value = 'local-changelog'
        table_manager.data = {'global': table, 'local': local_table}

        assignments = {
            'c1': ClientAssignment(actives={'changelog': [0]}, standbys={}),
            'c2': ClientAssignment(actives={'changelog': [1]}, standbys={}),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {'changelog': 3, 'local-changelog': 3})
        assert sorted(res['c1'].standbys['changelog']) == [1, 2]
        assert sorted(res['c2'].standbys['changelog']) == [0, 2]
        assert 'local-changelog' not in res['c1'].standbys

    def test_protocol_assignments(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'changelog'}
        assignor._member_urls = {'c1': 'http://a:6066'}
        assignments = {
            'c1': ClientAssignment(
                actives={'foo': [1], 'bar': [0]},
                standbys={'changelog': [0]},
            ),
        }
        res = assignor._protocol_assignments(
            assignments, {'http://a:6066': {'changelog': [1]}}, {'foo': 0})
        member_assignment = res['c1']
        assert member_assignment.assignment == [
            ('bar', [0]), ('changelog', [0]), ('foo', [1]),
        ]
        metadata = ClientMetadata.loads(
            assignor._decompress(member_assignment.user_data))
        assert metadata.url == 'http://a:6066'
        assert metadata.topic_groups == {'foo': 0}
        assert metadata.changelog_distribution == {
            'http://a:6066': {'changelog': [1]},
        }

    def test_perform_assignment(self, *, assignor, app, table_manager):
        assignor.replicas = 1
        cluster = new_cluster(foo=4, bar=4)
        member_metadata_mapping = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo', 'bar']),
            'c2': member_metadata(assignor, 'http://b:6066', ['foo', 'bar']),
        }
        res = assignor._perform_assignment(cluster, member_metadata_mapping)

        assert set(res) == {'c1', 'c2'}
        assignments = {
            member_id: ClientMetadata.loads(
                assignor._decompress(assignment.user_data)).assignment
            for member_id, assignment in res.items()
        }
        actives = {
            (topic, partition)
            for assignment in assignments.values()
            for topic, partitions in assignment.actives.items()
            for partition in partitions
        }
        assert actives == {
            (topic, partition)
            for topic in ('foo', 'bar')
            for partition in range(4)
        }
        for member_id, assignment in assignments.items():
            for topic in ('foo', 'bar'):
                # copartitioned topics get the same partitions
                assert (set(assignment.actives['foo']) ==
                        set(assignment.actives[topic]))
                assert (set(assignment.standbys['foo']) ==
                        set(assignment.standbys[topic]))
                # standbys are never colocated with their actives
                assert set(assignment.standbys[topic]).isdisjoint(
                    assignment.actives[topic])
            assert len(assignment.actives['foo']) == 2
            assert len(assignment.standbys['foo']) == 2

        # topics with the same number of partitions share a group id
        metadata = ClientMetadata.loads(
            assignor._decompress(res['c1'].user_data))
        assert metadata.topic_groups == {'foo': 0, 'bar': 0}
        assert metadata.url == 'http://a:6066'
        assert assignor._member_urls == {
            'c1': 'http://a:6066',
            'c2': 'http://b:6066',
        }

    def test_perform_assignment__is_sticky(self, *, assignor, table_manager):
        cluster = new_cluster(foo=4)
        existing = ClientAssignment(actives={'foo': [0, 1]}, standbys={})
        member_metadata_mapping = {
            'c1': member_metadata(
                assignor, 'http://a:6066', ['foo'], assignment=existing),
            'c2': member_metadata(
                assignor, 'http://b:6066', ['foo'],
                assignment=ClientAssignment(
                    actives={'foo': [2, 3]}, standbys={})),
        }
        res = assignor._perform_assignment(cluster, member_metadata_mapping)
        assignments = {
            member_id: ClientMetadata.loads(
                assignor._decompress(assignment.user_data)).assignment
            for member_id, assignment in res.items()
        }
        assert set(assignments['c1'].actives['foo']) == {0, 1}
        assert set(assignments['c2'].actives['foo']) == {2, 3}

    def test_assign__with_sensors(self, *, assignor, app, table_manager):
        cluster = new_cluster(foo=1)
        member_metadata_mapping = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo']),
        }
        app.sensors = Mock(name='sensors')
        app.tracer = None
        res = assignor.assign(cluster, member_metadata_mapping)
        assert set(res) == {'c1'}
        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)

    def test_assign__traced(self, *, assignor, app, table_manager):
        cluster = new_cluster(foo=1)
        member_metadata_mapping = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo']),
        }
        app.tracer = Mock(name='tracer')
        span = MagicMock(name='span')
        app.tracer.get_tracer.return_value.start_span.return_value = span
        res = assignor.assign(cluster, member_metadata_mapping)
        assert set(res) == {'c1'}
        app.tracer.get_tracer.assert_called_once_with('_faust')
        span.set_tag.assert_any_call('assignment', res)

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'changelog': [0], 'other': [0]},
            'http://b:6066': {'other': [1]},
        }
        assert assignor.table_metadata('changelog') == {
            'http://a:6066': {'changelog': [0]},
            'http://b:6066': {},
        }

    def test_tables_metadata(self, *, assignor):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0]}}
        assert assignor.tables_metadata() is assignor.changelog_distribution
