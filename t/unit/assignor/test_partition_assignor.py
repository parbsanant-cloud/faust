import opentracing
import pytest
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from mode.utils.mocks import Mock
from yarl import URL

from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP


def client_metadata(url, actives=None, standbys=None, topic_groups=None):
    return ClientMetadata(
        assignment=ClientAssignment(
            actives=actives or {}, standbys=standbys or {}),
        url=url,
        changelog_distribution={},
        topic_groups=topic_groups or {},
    )


def member_metadata(assignor, url, subscription, actives=None, standbys=None):
    return ConsumerProtocolMemberMetadata(
        assignor.version,
        list(subscription),
        client_metadata(url, actives=actives, standbys=standbys).dumps(),
    )


def cluster_metadata(partitions_by_topic):
    return Mock(
        name='cluster',
        partitions_for_topic=lambda topic: (
            set(range(partitions_by_topic[topic]))
            if topic in partitions_by_topic else None
        ),
    )


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        app.tables = Mock(name='tables', changelog_topics=set(), data={})
        return PartitionAssignor(app, replicas=0)

    @pytest.fixture()
    def tracer(self, *, app):
        tracer = app.tracer = Mock(name='tracer')
        tobj = tracer.get_tracer.return_value

        def start_span(operation_name=None, **kwargs):
            return opentracing.Span(
                tracer=tobj,
                context=opentracing.SpanContext(),
            )

        tobj.start_span = start_span
        return tracer

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_changelog_distribution_builds_tp_index(self, *, assignor):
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

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://a:6066': {'changelog': [3]},
        }
        app.producer.key_partition.return_value = TP('changelog', 3)

        assert assignor.key_store('changelog', b'k') == URL('http://a:6066')
        app.producer.key_partition.assert_called_once_with(
            'changelog', b'k')

    def test_table_metadata_filters_topic(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0], 'bar': [1]},
            'http://b:6066': {'bar': [2]},
        }

        assert assignor.table_metadata('foo') == {
            'http://a:6066': {'foo': [0]},
            'http://b:6066': {},
        }

    def test_tables_metadata(self, *, assignor):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0]}}

        assert assignor.tables_metadata() == assignor.changelog_distribution

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 1}

        assert assignor.group_for_topic('foo') == 1

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [2]})

        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('foo', 2)}

    def test_is_active_is_standby(self, *, assignor):
        assignor._active_tps = {TP('foo', 0)}
        assignor._standby_tps = {TP('foo', 1)}

        assert assignor.is_active(TP('foo', 0))
        assert not assignor.is_active(TP('foo', 1))
        assert assignor.is_standby(TP('foo', 1))
        assert not assignor.is_standby(TP('foo', 0))

    def test_compress_decompress_roundtrip(self, *, assignor):
        payload = b'{"assignment": "value"}' * 10

        compressed = assignor._compress(payload)

        assert compressed != payload
        assert assignor._decompress(compressed) == payload

    def test_metadata(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={})
        assignor._topic_groups = {'foo': 0}

        metadata = assignor.metadata({'foo'})

        assert metadata.version == assignor.version
        assert metadata.subscription == ['foo']
        client_meta = ClientMetadata.loads(
            metadata.user_data, serializer='json')
        assert client_meta.url == str(assignor._url)
        assert client_meta.assignment.actives == {'foo': [0]}
        assert client_meta.topic_groups == {'foo': 0}

    def test_on_assignment(self, *, assignor, app):
        app.tables.changelog_topics = {'changelog'}
        assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'changelog': [1]})
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution={
                str(app.conf.canonical_url): {'changelog': [1]},
            },
            topic_groups={'foo': 0, 'changelog': 0},
        )

        assignor.on_assignment(ConsumerProtocolMemberAssignment(
            assignor.version,
            sorted(assignment.kafka_protocol_assignment(app.tables)),
            assignor._compress(metadata.dumps()),
        ))

        assert assignor._active_tps == {TP('foo', 0)}
        assert assignor._standby_tps == {TP('changelog', 1)}
        assert assignor._topic_groups == {'foo': 0, 'changelog': 0}
        assert assignor._tps_url == {
            TP('changelog', 1): str(app.conf.canonical_url),
        }

    def test_on_assignment__mismatching_assignment(self, *, assignor, app):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution={},
        )

        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version,
                [('foo', [0, 1])],
                assignor._compress(metadata.dumps()),
            ))

    def test_on_assignment__mismatching_url(self, *, assignor, app):
        assignment = ClientAssignment(actives={}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://someone-else:6066',
            changelog_distribution={},
        )

        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version, [], assignor._compress(metadata.dumps())))

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo', 'bar'],
            'c3': ['baz'],
        }

        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)

        assert sorted(
            sorted(group) for group in groups) == [['bar', 'foo'], ['baz']]

    def test_group_co_subscribed__different_clients_split_groups(
            self, *, assignor):
        subscriptions = {'c1': ['foo'], 'c2': ['foo', 'bar']}

        groups = assignor._group_co_subscribed({'foo', 'bar'}, subscriptions)

        assert sorted(
            sorted(group) for group in groups) == [['bar'], ['foo']]

    def test_group_co_subscribed__topic_without_clients(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = cluster_metadata({'foo': 2, 'bar': 2, 'baz': 4})
        subscriptions = {'c1': ['foo', 'bar', 'baz']}

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)

        assert sorted(groups) == [2, 4]
        assert [sorted(group) for group in groups[2]] == [['bar', 'foo']]
        assert [sorted(group) for group in groups[4]] == [['baz']]

    def test_get_copartitioned_groups__ignores_missing_topics(
            self, *, assignor):
        cluster = cluster_metadata({'foo': 2})
        subscriptions = {'c1': ['foo', 'missing']}

        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, subscriptions)

        assert list(groups) == [2]
        assert [sorted(group) for group in groups[2]] == [['foo']]

    def test_get_changelog_distribution(self, *, assignor, app):
        app.tables.changelog_topics = {'changelog'}
        assignor._member_urls = {'c1': 'http://a:6066'}

        distribution = assignor._get_changelog_distribution({
            'c1': ClientAssignment(
                actives={'changelog': [0], 'foo': [0]},
                standbys={'changelog': [1]},
            ),
        })

        assert distribution == {'http://a:6066': {'changelog': [0]}}

    def test_global_table_standby_assignments(self, *, assignor, app):
        app.tables.data = {
            'global': Mock(
                is_global=True,
                _changelog_topic_name=Mock(return_value='global-changelog'),
            ),
            'local': Mock(
                is_global=False,
                _changelog_topic_name=Mock(return_value='local-changelog'),
            ),
        }
        assignments = {
            'c1': ClientAssignment(
                actives={'global-changelog': [0], 'local-changelog': [0]},
                standbys={},
            ),
            'c2': ClientAssignment(
                actives={'global-changelog': [1], 'local-changelog': [1]},
                standbys={},
            ),
        }

        assignor._global_table_standby_assignments(assignments, {
            'global-changelog': 2,
            'local-changelog': 2,
        })

        assert sorted(assignments['c1'].standbys['global-changelog']) == [1]
        assert sorted(assignments['c2'].standbys['global-changelog']) == [0]
        assert 'local-changelog' not in assignments['c1'].standbys

    def test_protocol_assignments(self, *, assignor, app):
        app.tables.changelog_topics = {'changelog'}
        assignor._member_urls = {'c1': 'http://a:6066'}
        assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'changelog': [1]})

        protocol_assignments = assignor._protocol_assignments(
            {'c1': assignment},
            {'http://a:6066': {'changelog': [0]}},
            {'foo': 0},
        )

        member_assignment = protocol_assignments['c1']
        assert member_assignment.version == assignor.version
        assert member_assignment.assignment == [
            ('changelog', [1]), ('foo', [0]),
        ]
        metadata = ClientMetadata.loads(
            assignor._decompress(member_assignment.user_data),
            serializer='json',
        )
        assert metadata.url == 'http://a:6066'
        assert metadata.topic_groups == {'foo': 0}
        assert metadata.changelog_distribution == {
            'http://a:6066': {'changelog': [0]},
        }

    def test_perform_assignment(self, *, assignor):
        cluster = cluster_metadata({'foo': 4, 'bar': 4})
        metadata = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo', 'bar']),
            'c2': member_metadata(assignor, 'http://b:6066', ['foo', 'bar']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        actives = {}
        for member_id, member_assignment in assignments.items():
            client_meta = ClientMetadata.loads(
                assignor._decompress(member_assignment.user_data),
                serializer='json',
            )
            actives[member_id] = client_meta.assignment.actives
            # copartitioned topics must be assigned the same partitions.
            assert (sorted(client_meta.assignment.actives['foo']) ==
                    sorted(client_meta.assignment.actives['bar']))
            assert client_meta.topic_groups == {'foo': 0, 'bar': 0}
        assert set(actives['c1']['foo']).isdisjoint(actives['c2']['foo'])
        assert set(actives['c1']['foo']) | set(actives['c2']['foo']) == {
            0, 1, 2, 3}
        assert assignor._member_urls == {
            'c1': 'http://a:6066',
            'c2': 'http://b:6066',
        }

    def test_perform_assignment__non_copartitioned_topics(self, *, assignor):
        cluster = cluster_metadata({'foo': 2, 'bar': 4})
        metadata = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo', 'bar']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        client_meta = ClientMetadata.loads(
            assignor._decompress(assignments['c1'].user_data),
            serializer='json',
        )
        assert sorted(client_meta.assignment.actives['foo']) == [0, 1]
        assert sorted(client_meta.assignment.actives['bar']) == [0, 1, 2, 3]
        assert client_meta.topic_groups == {'foo': 0, 'bar': 1}

    def test_perform_assignment__sticky_across_rebalance(self, *, assignor):
        cluster = cluster_metadata({'foo': 4})
        metadata = {
            'c1': member_metadata(
                assignor, 'http://a:6066', ['foo'],
                actives={'foo': [0, 1]}),
            'c2': member_metadata(
                assignor, 'http://b:6066', ['foo'],
                actives={'foo': [2, 3]}),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        actives = {}
        for member_id, member_assignment in assignments.items():
            client_meta = ClientMetadata.loads(
                assignor._decompress(member_assignment.user_data),
                serializer='json',
            )
            actives[member_id] = sorted(client_meta.assignment.actives['foo'])
        assert actives == {'c1': [0, 1], 'c2': [2, 3]}

    def test_assign__notifies_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        cluster = cluster_metadata({'foo': 2})
        metadata = {
            'c1': member_metadata(assignor, 'http://a:6066', ['foo']),
        }

        assignor.assign(cluster, metadata)

        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)
        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__memory_error_is_reraised(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(side_effect=MemoryError())

        with pytest.raises(MemoryError):
            assignor.assign(Mock(name='cluster'), {})

        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__errors_are_reported_to_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)

        with pytest.raises(UnboundLocalError):
            # the assignment is never returned when it fails.
            assignor.assign(Mock(name='cluster'), {})

        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)

    def test_assign__traced_when_tracer_set(self, *, assignor, app, tracer):
        assignor._assign = Mock(name='_assign')

        ret = assignor.assign(Mock(name='cluster'), {})

        assert ret is assignor._assign.return_value
        tracer.get_tracer.assert_called_once_with('_faust')
