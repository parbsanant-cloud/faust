from collections import Counter
import pytest
from kafka.coordinator.protocol import ConsumerProtocolMemberMetadata
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from mode.utils.mocks import Mock
from yarl import URL


def new_cluster(partitions_by_topic):
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic = (
        lambda topic: set(range(partitions_by_topic[topic]))
        if topic in partitions_by_topic else None
    )
    return cluster


def member_metadata(url, subscription, assignment=None, topic_groups=None):
    metadata = ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution={},
        topic_groups=topic_groups or {},
    )
    return ConsumerProtocolMemberMetadata(
        4, list(subscription), metadata.dumps())


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_compress_decompress_roundtrip(self, *, assignor):
        assert assignor._decompress(assignor._compress(b'foobar')) == b'foobar'

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo', 'bar'],
            'c3': ['baz'],
        }

        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)

        assert sorted(groups, key=len) == [{'baz'}, {'foo', 'bar'}]

    def test_group_co_subscribed__different_subscribers_split(
            self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo'],
        }

        groups = assignor._group_co_subscribed({'foo', 'bar'}, subscriptions)

        assert sorted(groups, key=sorted) == [{'bar'}, {'foo'}]

    def test_group_co_subscribed__no_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test_get_copartitioned_groups__grouped_by_partition_count(
            self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 8})
        subscriptions = {'c1': ['foo', 'bar', 'baz']}

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)

        assert list(groups[4]) == [{'foo', 'bar'}]
        assert list(groups[8]) == [{'baz'}]

    def test_get_copartitioned_groups__missing_topic_ignored(
            self, *, assignor):
        cluster = new_cluster({'foo': 4})
        subscriptions = {'c1': ['foo', 'missing']}

        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, subscriptions)

        assert list(groups) == [4]
        assert list(groups[4]) == [{'foo'}]

    def test_perform_assignment__actives_and_standbys(self, *, app):
        assignor = PartitionAssignor(app, replicas=1)
        cluster = new_cluster({'foo': 4, 'bar': 4})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo', 'bar']),
            'c2': member_metadata('http://c2:8000', ['foo', 'bar']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        assert set(assignments) == {'c1', 'c2'}
        actives = Counter()
        standbys = Counter()
        for client in assignments:
            client_assignment = assignor._get_client_metadata(
                _decoded(assignor, assignments[client])).assignment
            for topic, partitions in client_assignment.actives.items():
                actives.update(TP(topic, p) for p in partitions)
            for topic, partitions in client_assignment.standbys.items():
                standbys.update(TP(topic, p) for p in partitions)
            # copartitioned topics must be assigned the same partitions
            assert (sorted(client_assignment.actives['foo']) ==
                    sorted(client_assignment.actives['bar']))
            assert (sorted(client_assignment.standbys['foo']) ==
                    sorted(client_assignment.standbys['bar']))

        expected_tps = {
            TP(topic, partition)
            for topic in ('foo', 'bar')
            for partition in range(4)
        }
        assert set(actives) == expected_tps
        assert all(count == 1 for count in actives.values())
        assert set(standbys) == expected_tps
        assert all(count == 1 for count in standbys.values())

    def test_perform_assignment__no_standbys_when_no_replicas(self, *, app):
        assignor = PartitionAssignor(app, replicas=0)
        cluster = new_cluster({'foo': 2})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo']),
            'c2': member_metadata('http://c2:8000', ['foo']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        for client in assignments:
            client_assignment = assignor._get_client_metadata(
                _decoded(assignor, assignments[client])).assignment
            assert client_assignment.standbys['foo'] == []

    def test_perform_assignment__partial_subscription(self, *, app):
        assignor = PartitionAssignor(app, replicas=0)
        cluster = new_cluster({'foo': 2, 'bar': 2})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo', 'bar']),
            'c2': member_metadata('http://c2:8000', ['foo']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        assignment_by_client = {
            client: assignor._get_client_metadata(
                _decoded(assignor, assignment)).assignment
            for client, assignment in assignments.items()
        }
        # bar is only subscribed by c1, so c1 owns all of its partitions.
        assert sorted(assignment_by_client['c1'].actives['bar']) == [0, 1]
        assert 'bar' not in assignment_by_client['c2'].actives
        foo_actives = Counter(
            partition
            for assignment in assignment_by_client.values()
            for partition in assignment.actives['foo']
        )
        assert set(foo_actives) == {0, 1}
        assert all(count == 1 for count in foo_actives.values())

    def test_perform_assignment__topic_groups(self, *, app):
        assignor = PartitionAssignor(app, replicas=0)
        cluster = new_cluster({'foo': 2, 'baz': 4})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo', 'baz']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        topic_groups = assignor._get_client_metadata(
            _decoded(assignor, assignments['c1'])).topic_groups
        # groups are numbered by ascending partition count
        assert topic_groups == {'foo': 0, 'baz': 1}

    def test_perform_assignment__updates_member_urls(self, *, assignor):
        cluster = new_cluster({'foo': 2})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo']),
            'c2': member_metadata('http://c2:8000', ['foo']),
        }

        assignor._perform_assignment(cluster, metadata)

        assert assignor._member_urls == {
            'c1': 'http://c1:8000',
            'c2': 'http://c2:8000',
        }

    def test_perform_assignment__changelog_distribution(self, *, assignor):
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.changelog_topics = {'changelog'}
        assignor._table_manager.data = {}
        cluster = new_cluster({'foo': 2, 'changelog': 2})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo', 'changelog']),
        }

        assignments = assignor._perform_assignment(cluster, metadata)

        distribution = assignor._get_client_metadata(
            _decoded(assignor, assignments['c1'])).changelog_distribution
        assert set(distribution) == {'http://c1:8000'}
        # only changelog topics are part of the distribution
        assert set(distribution['http://c1:8000']) == {'changelog'}
        assert sorted(distribution['http://c1:8000']['changelog']) == [0, 1]

    def test_global_table_standby_assignments(self, *, assignor):
        table = Mock(name='table')
        table.is_global = True
        table._changelog_topic_name.return_value = 'changelog'
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.data = {'table': table}
        assignments = {
            'c1': ClientAssignment(actives={'changelog': [0]}, standbys={}),
            'c2': ClientAssignment(actives={'changelog': [1]}, standbys={}),
        }

        result = assignor._global_table_standby_assignments(
            assignments, {'changelog': 2})

        assert result['c1'].standbys['changelog'] == [1]
        assert result['c2'].standbys['changelog'] == [0]

    def test_global_table_standby_assignments__non_global_table(
            self, *, assignor):
        table = Mock(name='table')
        table.is_global = False
        assignor._table_manager = Mock(name='table_manager')
        assignor._table_manager.data = {'table': table}
        assignments = {
            'c1': ClientAssignment(actives={'changelog': [0]}, standbys={}),
        }

        result = assignor._global_table_standby_assignments(
            assignments, {'changelog': 2})

        assert result['c1'].standbys == {}

    def test_assign__protocol_roundtrip(self, *, app):
        assignor = PartitionAssignor(app, replicas=1)
        app.conf.canonical_url = URL('http://c1:8000')
        cluster = new_cluster({'foo': 4})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo']),
            'c2': member_metadata('http://c2:8000', ['foo']),
        }

        assignments = assignor.assign(cluster, metadata)

        assignor.on_assignment(assignments['c1'])
        client_assignment = assignor._assignment
        assert assignor.assigned_actives() == client_assignment.active_tps
        assert assignor.assigned_standbys() == client_assignment.standby_tps
        assert all(assignor.is_active(tp)
                   for tp in client_assignment.active_tps)
        assert all(assignor.is_standby(tp)
                   for tp in client_assignment.standby_tps)
        assert not any(assignor.is_standby(tp)
                       for tp in client_assignment.active_tps)
        assert assignor.group_for_topic('foo') == 0

    def test_on_assignment__url_mismatch(self, *, app):
        assignor = PartitionAssignor(app, replicas=0)
        app.conf.canonical_url = URL('http://c1:8000')
        cluster = new_cluster({'foo': 2})
        metadata = {
            'c1': member_metadata('http://c1:8000', ['foo']),
            'c2': member_metadata('http://c2:8000', ['foo']),
        }
        assignments = assignor.assign(cluster, metadata)

        with pytest.raises(AssertionError):
            assignor.on_assignment(assignments['c2'])

    def test_assign__calls_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        cluster = new_cluster({'foo': 2})
        metadata = {'c1': member_metadata('http://c1:8000', ['foo'])}

        assignor.assign(cluster, metadata)

        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start())
        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__error_notifies_sensors(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(side_effect=exc)

        # NOTE: assignment is never bound when _perform_assignment raises,
        # so the failure surfaces as UnboundLocalError.  This asserts the
        # sensor is still notified of the original error.
        with pytest.raises(UnboundLocalError):
            assignor.assign(new_cluster({}), {})

        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start(), exc)

    def test_assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(side_effect=MemoryError())

        with pytest.raises(MemoryError):
            assignor.assign(new_cluster({}), {})

        app.sensors.on_assignment_error.assert_not_called()

    def test_assign__traced_when_tracer_set(self, *, assignor, app):
        assignor._trace_assign = Mock(name='_trace_assign')
        app.tracer = Mock(name='tracer')

        ret = assignor.assign(new_cluster({}), {})

        assert ret is assignor._trace_assign()

    def test_changelog_distribution_setter(self, *, assignor):
        assignor.changelog_distribution = {
            'http://c1:8000': {'foo': [0, 1]},
            'http://c2:8000': {'foo': [2]},
        }

        assert assignor._tps_url == {
            TP('foo', 0): 'http://c1:8000',
            TP('foo', 1): 'http://c1:8000',
            TP('foo', 2): 'http://c2:8000',
        }
        assert assignor.tables_metadata() == assignor.changelog_distribution

    def test_table_metadata__filters_topics(self, *, assignor):
        assignor.changelog_distribution = {
            'http://c1:8000': {'foo': [0], 'bar': [1]},
        }

        assert assignor.table_metadata('foo') == {
            'http://c1:8000': {'foo': [0]},
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://c1:8000': {'foo': [0]},
            'http://c2:8000': {'foo': [1]},
        }
        app.producer.key_partition.return_value = TP('foo', 1)

        assert assignor.key_store('foo', b'k') == URL('http://c2:8000')
        app.producer.key_partition.assert_called_once_with('foo', b'k')


def _decoded(assignor, protocol_assignment):
    """Reconstruct member metadata from a protocol assignment."""
    return ConsumerProtocolMemberMetadata(
        assignor.version, [],
        assignor._decompress(protocol_assignment.user_data))
