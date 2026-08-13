import pytest
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from yarl import URL

from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from mode.utils.mocks import Mock

TP1 = TP('foo', 0)
TP2 = TP('foo', 1)


def new_metadata(url: str,
                 subscription,
                 assignment: ClientAssignment = None,
                 changelog_distribution=None,
                 topic_groups=None) -> ConsumerProtocolMemberMetadata:
    metadata = ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution=changelog_distribution or {},
        topic_groups=topic_groups or {},
    )
    return ConsumerProtocolMemberMetadata(
        4, list(subscription), metadata.dumps())


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    @pytest.fixture()
    def cluster(self):
        def partitions_for_topic(topic):
            return {
                'foo': {0, 1, 2, 3},
                'bar': {0, 1, 2, 3},
                'baz': {0, 1},
            }.get(topic)
        return Mock(partitions_for_topic=partitions_for_topic)

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}

        assert assignor.group_for_topic('foo') == 3
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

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
        assignor.changelog_distribution = {'http://a:6066': {'foo': [3]}}
        app.producer.key_partition = Mock(return_value=TP('foo', 3))

        assert assignor.key_store('foo', b'k') == URL('http://a:6066')
        app.producer.key_partition.assert_called_once_with('foo', b'k')

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:6066': {'foo': [0], 'bar': [1]},
            'http://b:6066': {'bar': [0]},
        }

        assert assignor.table_metadata('foo') == {
            'http://a:6066': {'foo': [0]},
            'http://b:6066': {},
        }

    def test_tables_metadata(self, *, assignor):
        assignor.changelog_distribution = {'http://a:6066': {'foo': [0]}}

        assert assignor.tables_metadata() is assignor.changelog_distribution

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'bar': [3]})

        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('bar', 3)}

    def test_is_active_is_standby(self, *, assignor):
        assignor._active_tps = {TP1}
        assignor._standby_tps = {TP2}

        assert assignor.is_active(TP1)
        assert not assignor.is_active(TP2)
        assert assignor.is_standby(TP2)
        assert not assignor.is_standby(TP1)

    def test_compress_decompress(self, *, assignor):
        payload = b'{"foo": 1}' * 100

        compressed = assignor._compress(payload)

        assert compressed != payload
        assert assignor._decompress(compressed) == payload

    def test_metadata(self, *, assignor, app):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={})
        assignor._topic_groups = {'foo': 0}

        metadata = assignor.metadata({'foo'})

        assert metadata.subscription == ['foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(app.conf.canonical_url)
        assert client_metadata.assignment.actives == {'foo': [0]}
        assert client_metadata.topic_groups == {'foo': 0}

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {'foo': [0], 'bar': [1]}, {'bar'}) == {'bar': [1]}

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

    def test_get_copartitioned_groups(self, *, assignor, cluster):
        subscriptions = {
            'client1': ['foo', 'bar', 'baz'],
            'client2': ['foo', 'bar', 'baz'],
        }

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)

        # topics are copartitioned when co-subscribed and having
        # the same number of partitions
        assert list(groups[4]) == [{'foo', 'bar'}]
        assert list(groups[2]) == [{'baz'}]

    def test_get_copartitioned_groups__separate_subscriptions(
            self, *, assignor, cluster):
        subscriptions = {
            'client1': ['foo'],
            'client2': ['bar'],
        }

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)

        assert sorted(groups[4], key=lambda t: sorted(t)) == [
            {'bar'}, {'foo'},
        ]

    def test_get_copartitioned_groups__ignores_missing_topics(
            self, *, assignor, cluster):
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'client1': ['foo', 'missing']})

        assert dict(groups) == {4: groups[4]}
        assert list(groups[4]) == [{'foo'}]

    def test_update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'client1': ClientMetadata(
                assignment=ClientAssignment(actives={}, standbys={}),
                url='http://a:6066',
                changelog_distribution={}),
        })

        assert assignor._member_urls == {'client1': 'http://a:6066'}

    def test_get_changelog_distribution(self, *, assignor):
        assignor._table_manager = Mock(changelog_topics={'changelog'})
        assignor._member_urls = {'client1': 'http://a:6066'}
        assignments = {
            'client1': ClientAssignment(
                actives={'changelog': [0], 'foo': [0]},
                standbys={'changelog': [1]},
            ),
        }

        assert assignor._get_changelog_distribution(assignments) == {
            'http://a:6066': {'changelog': [0]},
        }

    def test_protocol_assignments(self, *, assignor):
        assignor._table_manager = Mock(changelog_topics=set())
        assignor._member_urls = {'client1': 'http://a:6066'}
        assignments = {
            'client1': ClientAssignment(
                actives={'foo': [1], 'bar': [0]}, standbys={}),
        }

        protocol = assignor._protocol_assignments(
            assignments, {'http://a:6066': {}}, {'foo': 0, 'bar': 0})

        member = protocol['client1']
        assert isinstance(member, ConsumerProtocolMemberAssignment)
        assert member.assignment == [('bar', [0]), ('foo', [1])]
        metadata = ClientMetadata.loads(
            assignor._decompress(member.user_data))
        assert metadata.url == 'http://a:6066'
        assert metadata.topic_groups == {'foo': 0, 'bar': 0}

    def test_global_table_standby_assignments(self, *, assignor):
        table = Mock(is_global=True)
        table._changelog_topic_name.return_value = 'changelog'
        assignor._table_manager = Mock(data={'table': table})
        assignments = {
            'client1': ClientAssignment(
                actives={'changelog': [0]}, standbys={}),
            'client2': ClientAssignment(
                actives={'changelog': [1]}, standbys={}),
        }

        assignor._global_table_standby_assignments(
            assignments, {'changelog': 3})

        assert sorted(assignments['client1'].standbys['changelog']) == [1, 2]
        assert sorted(assignments['client2'].standbys['changelog']) == [0, 2]

    def test_global_table_standby_assignments__not_global(self, *, assignor):
        table = Mock(is_global=False)
        assignor._table_manager = Mock(data={'table': table})
        assignments = {
            'client1': ClientAssignment(
                actives={'changelog': [0]}, standbys={}),
        }

        assignor._global_table_standby_assignments(assignments, {})

        assert assignments['client1'].standbys == {}

    def test_on_assignment(self, *, assignor, app):
        client_assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'changelog': [1]})
        assignor._table_manager = Mock(changelog_topics={'changelog'})
        metadata = ClientMetadata(
            assignment=client_assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution={
                str(app.conf.canonical_url): {'changelog': [1]},
            },
            topic_groups={'foo': 0},
        )
        assignment = ConsumerProtocolMemberAssignment(
            4,
            sorted(client_assignment.kafka_protocol_assignment(
                assignor._table_manager)),
            assignor._compress(metadata.dumps()),
        )

        assignor.on_assignment(assignment)

        assert assignor._active_tps == {TP('foo', 0)}
        assert assignor._standby_tps == {TP('changelog', 1)}
        assert assignor._topic_groups == {'foo': 0}
        assert assignor._tps_url == {
            TP('changelog', 1): str(app.conf.canonical_url),
        }

    def test_on_assignment__mismatching_assignment(self, *, assignor, app):
        assignor._table_manager = Mock(changelog_topics=set())
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url=str(app.conf.canonical_url),
            changelog_distribution={},
        )
        assignment = ConsumerProtocolMemberAssignment(
            4, [('foo', [0, 1])], assignor._compress(metadata.dumps()))

        with pytest.raises(AssertionError):
            assignor.on_assignment(assignment)

    def test_on_assignment__mismatching_url(self, *, assignor):
        assignor._table_manager = Mock(changelog_topics=set())
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url='http://someone-else:6066',
            changelog_distribution={},
        )
        assignment = ConsumerProtocolMemberAssignment(
            4, [('foo', [0])], assignor._compress(metadata.dumps()))

        with pytest.raises(AssertionError):
            assignor.on_assignment(assignment)

    def test_assign__notifies_sensors(self, *, assignor, app, cluster):
        app.sensors = Mock()
        assignor._perform_assignment = Mock(return_value={'client1': None})

        assert assignor.assign(cluster, {}) == {'client1': None}

        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start())
        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__on_error(self, *, assignor, app, cluster):
        app.sensors = Mock()
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)

        # the assignment is never returned when it failed
        with pytest.raises(UnboundLocalError):
            assignor.assign(cluster, {})

        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start(), exc)
        app.sensors.on_assignment_completed.assert_not_called()

    def test_assign__memory_error_propagates(self, *, assignor, app, cluster):
        app.sensors = Mock()
        assignor._perform_assignment = Mock(side_effect=MemoryError())

        with pytest.raises(MemoryError):
            assignor.assign(cluster, {})

        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__with_tracer(self, *, assignor, app, cluster):
        assignor._trace_assign = Mock()
        app.tracer = Mock()

        assert assignor.assign(cluster, {}) is assignor._trace_assign()

    def test_trace_assign(self, *, assignor, app, cluster):
        app.tracer = Mock()
        span = app.tracer.get_tracer.return_value.start_span.return_value
        span.__enter__ = Mock(return_value=span)
        span.__exit__ = Mock(return_value=None)
        assignor._assign = Mock()

        result = assignor._trace_assign(cluster, {})

        assignor._assign.assert_called_once_with(cluster, {})
        assert result is assignor._assign.return_value
        span.set_tag.assert_called_with('assignment', result)

    def test_perform_assignment(self, *, assignor, cluster):
        assignor._table_manager = Mock(changelog_topics=set(), data={})
        member_metadata = {
            'client1': new_metadata('http://a:6066', ['foo', 'bar']),
            'client2': new_metadata('http://b:6066', ['foo', 'bar']),
        }

        protocol = assignor._perform_assignment(cluster, member_metadata)

        assert set(protocol) == {'client1', 'client2'}
        actives = {}
        for client, member in protocol.items():
            metadata = ClientMetadata.loads(
                assignor._decompress(member.user_data))
            assert metadata.topic_groups == {'foo': 0, 'bar': 0}
            for topic, partitions in metadata.assignment.actives.items():
                for partition in partitions:
                    assert TP(topic, partition) not in actives
                    actives[TP(topic, partition)] = client
            # no standbys as replicas=0
            assert not any(metadata.assignment.standbys.values())
        # every partition of every copartitioned topic assigned exactly once
        assert set(actives) == {
            TP(topic, partition)
            for topic in ('foo', 'bar')
            for partition in range(4)
        }
        # copartitioned topics assigned to the same client
        assert all(
            actives[TP('foo', partition)] == actives[TP('bar', partition)]
            for partition in range(4)
        )

    def test_perform_assignment__is_sticky(self, *, assignor, cluster):
        assignor._table_manager = Mock(changelog_topics=set(), data={})
        assignment = ClientAssignment(
            actives={'foo': [0, 1], 'bar': [0, 1]},
            standbys={'foo': [], 'bar': []},
        )
        member_metadata = {
            'client1': new_metadata(
                'http://a:6066', ['foo', 'bar'], assignment),
            'client2': new_metadata(
                'http://b:6066', ['foo', 'bar'],
                ClientAssignment(
                    actives={'foo': [2, 3], 'bar': [2, 3]},
                    standbys={'foo': [], 'bar': []},
                )),
        }

        protocol = assignor._perform_assignment(cluster, member_metadata)

        metadata = ClientMetadata.loads(
            assignor._decompress(protocol['client1'].user_data))
        assert sorted(metadata.assignment.actives['foo']) == [0, 1]
        assert sorted(metadata.assignment.actives['bar']) == [0, 1]

    def test_perform_assignment__with_standbys(self, *, app, cluster):
        assignor = PartitionAssignor(app, replicas=1)
        assignor._table_manager = Mock(changelog_topics=set(), data={})
        member_metadata = {
            'client1': new_metadata('http://a:6066', ['baz']),
            'client2': new_metadata('http://b:6066', ['baz']),
        }

        protocol = assignor._perform_assignment(cluster, member_metadata)

        standbys = {}
        for client, member in protocol.items():
            metadata = ClientMetadata.loads(
                assignor._decompress(member.user_data))
            actives = set(metadata.assignment.actives['baz'])
            for partition in metadata.assignment.standbys['baz']:
                # never standby for a partition we are active for
                assert partition not in actives
                standbys[partition] = client
        assert set(standbys) == {0, 1}

    def test_perform_assignment__changelog_distribution(
            self, *, assignor, cluster):
        assignor._table_manager = Mock(changelog_topics={'foo'}, data={})
        member_metadata = {
            'client1': new_metadata('http://a:6066', ['foo']),
            'client2': new_metadata('http://b:6066', ['foo']),
        }

        protocol = assignor._perform_assignment(cluster, member_metadata)

        metadata = ClientMetadata.loads(
            assignor._decompress(protocol['client1'].user_data))
        distribution = metadata.changelog_distribution
        assert set(distribution) == {'http://a:6066', 'http://b:6066'}
        assert sorted(
            partition
            for topics in distribution.values()
            for partition in topics['foo']
        ) == [0, 1, 2, 3]

    def test_perform_assignment__missing_topic_not_assigned(
            self, *, assignor, cluster):
        assignor._table_manager = Mock(changelog_topics=set(), data={})
        member_metadata = {
            'client1': new_metadata('http://a:6066', ['foo', 'missing']),
        }

        protocol = assignor._perform_assignment(cluster, member_metadata)

        metadata = ClientMetadata.loads(
            assignor._decompress(protocol['client1'].user_data))
        assert 'missing' not in metadata.assignment.actives
        assert 'missing' not in metadata.topic_groups
