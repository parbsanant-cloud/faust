from typing import List, Mapping, Set
import pytest
from kafka.coordinator.protocol import ConsumerProtocolMemberMetadata
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from mode.utils.mocks import MagicMock, Mock
from yarl import URL


def new_cluster(topics: Mapping[str, int]) -> Mock:
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic.side_effect = lambda topic: (
        set(range(topics[topic])) if topic in topics else None
    )
    return cluster


def member_metadata(assignor: PartitionAssignor,
                    subscription: List[str],
                    url: str) -> ConsumerProtocolMemberMetadata:
    metadata = ClientMetadata(
        assignment=ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution={},
    )
    return ConsumerProtocolMemberMetadata(
        assignor.version, list(subscription), metadata.dumps())


def actives_for(assignor: PartitionAssignor, protocol_assignment) -> Set[TP]:
    metadata = ClientMetadata.loads(
        assignor._decompress(protocol_assignment.user_data))
    return metadata.assignment.active_tps


class test_PartitionAssignor:

    @pytest.fixture()
    def table_manager(self):
        return Mock(name='table_manager', changelog_topics=set(), data={})

    @pytest.fixture()
    def assignor(self, *, app, table_manager):
        assignor = PartitionAssignor(app, replicas=0)
        assignor._table_manager = table_manager
        return assignor

    def test_constructor(self, *, assignor, app):
        assert assignor.app is app
        assert assignor.replicas == 0
        assert assignor._assignment.actives == {}
        assert assignor._assignment.standbys == {}
        assert assignor.changelog_distribution == {}

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_url(self, *, assignor, app):
        assert assignor._url == app.conf.canonical_url

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 3}
        assert assignor.group_for_topic('foo') == 3
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

    def test_changelog_distribution_setter(self, *, assignor):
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

    def test_table_metadata(self, *, assignor):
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
        assert assignor.tables_metadata() is assignor.changelog_distribution

    def test_assigned_actives_and_standbys(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo': [2]})
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('foo', 2)}

    def test_is_active_and_is_standby(self, *, assignor):
        assignor._active_tps = {TP('foo', 0)}
        assignor._standby_tps = {TP('foo', 1)}
        assert assignor.is_active(TP('foo', 0))
        assert not assignor.is_active(TP('foo', 1))
        assert assignor.is_standby(TP('foo', 1))
        assert not assignor.is_standby(TP('foo', 0))

    def test_compress_decompress(self, *, assignor):
        payload = b'{"foo": [0, 1, 2]}' * 10
        compressed = assignor._compress(payload)
        assert compressed != payload
        assert assignor._decompress(compressed) == payload

    def test_topics_filtered(self, *, assignor):
        assignment = {'foo': [0], 'bar': [1]}
        assert assignor._topics_filtered(assignment, {'foo'}) == {'foo': [0]}
        assert assignor._topics_filtered(assignment, set()) == {}

    def test_metadata(self, *, assignor, app):
        metadata = assignor.metadata({'foo', 'bar'})
        assert sorted(metadata.subscription) == ['bar', 'foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(app.conf.canonical_url)
        assert client_metadata.assignment == assignor._assignment

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo', 'bar'],
            'client3': ['baz'],
        }
        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)
        assert sorted(sorted(group) for group in groups) == [
            ['bar', 'foo'], ['baz'],
        ]

    def test_group_co_subscribed__no_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'client1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 2})
        subscriptions = {'client1': ['foo', 'bar', 'baz']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert sorted(groups) == [2, 4]
        assert [sorted(t) for t in groups[4]] == [['bar', 'foo']]
        assert [sorted(t) for t in groups[2]] == [['baz']]

    def test_get_copartitioned_groups__missing_topic(self, *, assignor):
        cluster = new_cluster({'foo': 4})
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'client1': ['foo', 'missing']})
        assert sorted(groups) == [4]
        assert [sorted(t) for t in groups[4]] == [['foo']]

    def test_update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'client1': Mock(url='http://a:6066'),
            'client2': Mock(url='http://b:6066'),
        })
        assert assignor._member_urls == {
            'client1': 'http://a:6066',
            'client2': 'http://b:6066',
        }

    def test_get_changelog_distribution(self, *, assignor, table_manager):
        table_manager.changelog_topics = {'changelog'}
        assignor._member_urls = {'client1': 'http://a:6066'}
        distribution = assignor._get_changelog_distribution({
            'client1': ClientAssignment(
                actives={'changelog': [0], 'foo': [0]}, standbys={}),
        })
        assert distribution == {'http://a:6066': {'changelog': [0]}}

    def test_assign(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4})
        metadata = {
            'client1': member_metadata(
                assignor, ['foo', 'bar'], 'http://a:6066'),
            'client2': member_metadata(
                assignor, ['foo', 'bar'], 'http://b:6066'),
        }
        assignment = assignor.assign(cluster, metadata)
        assert set(assignment) == {'client1', 'client2'}

        actives = {
            client: actives_for(assignor, protocol_assignment)
            for client, protocol_assignment in assignment.items()
        }
        all_actives = [tp for tps in actives.values() for tp in tps]
        # every partition of every topic assigned exactly once
        assert len(all_actives) == len(set(all_actives)) == 8
        assert {tp.topic for tp in all_actives} == {'foo', 'bar'}
        for client, tps in actives.items():
            # copartitioned topics get the same partitions
            assert ({tp.partition for tp in tps if tp.topic == 'foo'} ==
                    {tp.partition for tp in tps if tp.topic == 'bar'})
            assert len(tps) == 4

        # the protocol assignment matches the metadata assignment
        for client, protocol_assignment in assignment.items():
            assert set(
                TP(topic, partition)
                for topic, partitions in protocol_assignment.assignment
                for partition in partitions
            ) == actives[client]

    def test_assign__with_standbys(self, *, app, table_manager):
        assignor = PartitionAssignor(app, replicas=1)
        assignor._table_manager = table_manager
        cluster = new_cluster({'foo': 4})
        metadata = {
            client: member_metadata(assignor, ['foo'], f'http://{client}:6066')
            for client in ('client1', 'client2', 'client3')
        }
        assignment = assignor.assign(cluster, metadata)
        standbys = []
        for protocol_assignment in assignment.values():
            client_metadata = ClientMetadata.loads(
                assignor._decompress(protocol_assignment.user_data))
            standbys.extend(client_metadata.assignment.standby_tps)
        assert len(standbys) == 4
        assert {tp.partition for tp in standbys} == {0, 1, 2, 3}

    def test_assign__topic_groups(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'baz': 2})
        metadata = {
            'client1': member_metadata(
                assignor, ['foo', 'baz'], 'http://a:6066'),
        }
        assignment = assignor.assign(cluster, metadata)
        client_metadata = ClientMetadata.loads(
            assignor._decompress(assignment['client1'].user_data))
        # groups are numbered in order of partition count
        assert client_metadata.topic_groups == {'baz': 0, 'foo': 1}

    def test_assign__with_tracer(self, *, assignor, app):
        tracer = app.tracer = MagicMock(name='tracer')
        app._span_add_default_tags = Mock()
        cluster = new_cluster({'foo': 2})
        metadata = {
            'client1': member_metadata(assignor, ['foo'], 'http://a:6066'),
        }
        assignment = assignor.assign(cluster, metadata)
        assert set(assignment) == {'client1'}
        tracer.get_tracer.assert_called_once_with('_faust')
        span = tracer.get_tracer.return_value.start_span.return_value
        span.set_tag.assert_called_once_with('assignment', assignment)

    def test_assign__sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        cluster = new_cluster({'foo': 2})
        metadata = {
            'client1': member_metadata(assignor, ['foo'], 'http://a:6066'),
        }
        assignor.assign(cluster, metadata)
        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)
        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__error_is_reported_to_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)
        # NOTE: _assign() returns the (unbound) assignment after handling
        # the error, so the original exception is masked by an
        # UnboundLocalError.  Characterizing current behavior here.
        with pytest.raises(UnboundLocalError):
            assignor.assign(new_cluster({'foo': 2}), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)

    def test_assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor.assign(new_cluster({'foo': 2}), {})
        app.sensors.on_assignment_error.assert_not_called()

    def test_global_table_standby_assignments(self, *, assignor,
                                              table_manager):
        table = Mock(name='table', is_global=True)
        table._changelog_topic_name.return_value = 'changelog'
        table_manager.data = {'table': table}
        assignments = {
            'client1': ClientAssignment(
                actives={'changelog': [0]}, standbys={}),
            'client2': ClientAssignment(
                actives={'changelog': [1]}, standbys={}),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {'changelog': 2})
        assert sorted(res['client1'].standbys['changelog']) == [1]
        assert sorted(res['client2'].standbys['changelog']) == [0]

    def test_global_table_standby_assignments__not_global(
            self, *, assignor, table_manager):
        table = Mock(name='table', is_global=False)
        table_manager.data = {'table': table}
        assignments = {
            'client1': ClientAssignment(
                actives={'changelog': [0]}, standbys={}),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {'changelog': 2})
        assert res['client1'].standbys == {}

    def test_on_assignment(self, *, assignor, app, table_manager):
        table_manager.changelog_topics = {'foo-changelog'}
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo-changelog': [2]})
        changelog_distribution = {
            str(app.conf.canonical_url): {'foo-changelog': [0]},
        }
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution=changelog_distribution,
            topic_groups={'foo': 0},
        )
        protocol_assignment = Mock(
            name='assignment',
            assignment=sorted(
                assignment.kafka_protocol_assignment(table_manager)),
            user_data=assignor._compress(metadata.dumps()),
        )
        assignor.on_assignment(protocol_assignment)
        assert assignor._assignment == assignment
        assert assignor._topic_groups == {'foo': 0}
        assert assignor.assigned_actives() == {TP('foo', 0), TP('foo', 1)}
        assert assignor.assigned_standbys() == {TP('foo-changelog', 2)}
        assert assignor.is_active(TP('foo', 0))
        assert assignor.is_standby(TP('foo-changelog', 2))
        assert assignor.changelog_distribution == changelog_distribution
        assert assignor._tps_url[TP('foo-changelog', 0)] == \
            str(app.conf.canonical_url)

    def test_on_assignment__mismatched_assignment(self, *, assignor, app,
                                                  table_manager):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url=str(app.conf.canonical_url),
            changelog_distribution={},
        )
        protocol_assignment = Mock(
            name='assignment',
            assignment=[('foo', [0, 1])],
            user_data=assignor._compress(metadata.dumps()),
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(protocol_assignment)

    def test_on_assignment__mismatched_url(self, *, assignor, table_manager):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://some-other-host:6066',
            changelog_distribution={},
        )
        protocol_assignment = Mock(
            name='assignment',
            assignment=sorted(
                assignment.kafka_protocol_assignment(table_manager)),
            user_data=assignor._compress(metadata.dumps()),
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(protocol_assignment)

    def test_assign_then_on_assignment_round_trip(self, *, app,
                                                  table_manager):
        assignor = PartitionAssignor(app, replicas=0)
        assignor._table_manager = table_manager
        cluster = new_cluster({'foo': 4})
        metadata = {
            'client1': member_metadata(
                assignor, ['foo'], str(app.conf.canonical_url)),
        }
        assignment = assignor.assign(cluster, metadata)
        assignor.on_assignment(assignment['client1'])
        assert assignor.assigned_actives() == {
            TP('foo', partition) for partition in range(4)
        }

    def test_assign_is_sticky(self, *, assignor, app):
        cluster = new_cluster({'foo': 4})
        urls = {
            'client1': 'http://a:6066',
            'client2': 'http://b:6066',
        }
        metadata = {
            client: member_metadata(assignor, ['foo'], url)
            for client, url in urls.items()
        }
        first = assignor.assign(cluster, metadata)
        first_actives = {
            client: actives_for(assignor, asgn)
            for client, asgn in first.items()
        }

        # rebalance with the same membership: everyone keeps their partitions
        metadata = {
            client: ConsumerProtocolMemberMetadata(
                assignor.version, ['foo'],
                ClientMetadata.loads(
                    assignor._decompress(first[client].user_data)).dumps(),
            )
            for client in urls
        }
        second = assignor.assign(cluster, metadata)
        second_actives = {
            client: actives_for(assignor, asgn)
            for client, asgn in second.items()
        }
        assert second_actives == first_actives
