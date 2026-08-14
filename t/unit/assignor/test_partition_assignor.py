from collections import defaultdict

import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP
from kafka.coordinator.protocol import ConsumerProtocolMemberMetadata
from mode.utils.mocks import MagicMock, Mock
from yarl import URL


def new_member_metadata(url, subscription, actives=None, standbys=None,
                        changelog_distribution=None, topic_groups=None):
    metadata = ClientMetadata(
        assignment=ClientAssignment(
            actives=actives if actives is not None else {},
            standbys=standbys if standbys is not None else {},
        ),
        url=url,
        changelog_distribution=(
            changelog_distribution if changelog_distribution is not None
            else {}),
        topic_groups=topic_groups if topic_groups is not None else {},
    )
    return ConsumerProtocolMemberMetadata(
        4, list(subscription), metadata.dumps())


def new_cluster(partitions_by_topic):
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic.side_effect = lambda topic: (
        set(range(partitions_by_topic[topic]))
        if topic in partitions_by_topic else None
    )
    return cluster


def assignment_of(assignor, member_assignment):
    metadata = ClientMetadata.loads(
        assignor._decompress(member_assignment.user_data))
    return metadata.assignment


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    @pytest.fixture()
    def table_manager(self, *, assignor):
        table_manager = assignor._table_manager = Mock(name='table_manager')
        table_manager.changelog_topics = set()
        table_manager.data = {}
        return table_manager

    def test_constructor(self, *, assignor, app):
        assert assignor.app is app
        assert assignor._table_manager is app.tables
        assert assignor._assignment.actives == {}
        assert assignor._assignment.standbys == {}
        assert assignor.changelog_distribution == {}

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_changelog_distribution_setter(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:8000': {'foo-changelog': [0, 1]},
            'http://b:8000': {'foo-changelog': [2]},
        }
        assert assignor._tps_url == {
            TP('foo-changelog', 0): 'http://a:8000',
            TP('foo-changelog', 1): 'http://a:8000',
            TP('foo-changelog', 2): 'http://b:8000',
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://a:8000': {'foo-changelog': [3]},
        }
        app.producer.key_partition.return_value = TP('foo-changelog', 3)
        assert assignor.key_store('foo-changelog', b'k') == URL(
            'http://a:8000')
        app.producer.key_partition.assert_called_once_with(
            'foo-changelog', b'k')

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:8000': {'foo-changelog': [0], 'bar-changelog': [0]},
            'http://b:8000': {'bar-changelog': [1]},
        }
        assert assignor.table_metadata('foo-changelog') == {
            'http://a:8000': {'foo-changelog': [0]},
            'http://b:8000': {},
        }

    def test_tables_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:8000': {'foo-changelog': [0]},
        }
        assert assignor.tables_metadata() is assignor.changelog_distribution

    def test_group_for_topic(self, *, assignor):
        assignor._topic_groups = {'foo': 1}
        assert assignor.group_for_topic('foo') == 1
        with pytest.raises(KeyError):
            assignor.group_for_topic('bar')

    def test_metadata(self, *, assignor, app):
        metadata = assignor.metadata({'foo', 'bar'})
        assert sorted(metadata.subscription) == ['bar', 'foo']
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(app.conf.canonical_url)
        assert client_metadata.assignment.actives == {}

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

    def test_on_assignment(self, *, assignor, app, table_manager):
        table_manager.changelog_topics = {'foo-changelog'}
        assignment = ClientAssignment(
            actives={'foo': [0, 1]}, standbys={'foo-changelog': [2]})
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution={
                str(app.conf.canonical_url): {'foo-changelog': [0]},
            },
            topic_groups={'foo': 0},
        )
        member_assignment = Mock(name='assignment')
        member_assignment.assignment = sorted(
            assignment.kafka_protocol_assignment(table_manager))
        member_assignment.user_data = assignor._compress(metadata.dumps())

        assignor.on_assignment(member_assignment)

        assert assignor._assignment.actives == {'foo': [0, 1]}
        assert assignor._topic_groups == {'foo': 0}
        assert assignor._active_tps == {TP('foo', 0), TP('foo', 1)}
        assert assignor._standby_tps == {TP('foo-changelog', 2)}
        assert assignor._tps_url == {
            TP('foo-changelog', 0): str(app.conf.canonical_url),
        }

    def test_on_assignment__mismatch(self, *, assignor, app, table_manager):
        metadata = ClientMetadata(
            assignment=ClientAssignment(actives={'foo': [0]}, standbys={}),
            url=str(app.conf.canonical_url),
            changelog_distribution={},
        )
        member_assignment = Mock(name='assignment')
        member_assignment.assignment = [('foo', [1])]
        member_assignment.user_data = assignor._compress(metadata.dumps())
        with pytest.raises(AssertionError):
            assignor.on_assignment(member_assignment)

    def test_on_assignment__url_mismatch(self, *, assignor, table_manager):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://other:8000',
            changelog_distribution={},
        )
        member_assignment = Mock(name='assignment')
        member_assignment.assignment = sorted(
            assignment.kafka_protocol_assignment(table_manager))
        member_assignment.user_data = assignor._compress(metadata.dumps())
        with pytest.raises(AssertionError):
            assignor.on_assignment(member_assignment)

    def test_compress_decompress_roundtrip(self, *, assignor):
        assert assignor._decompress(assignor._compress(b'foo' * 100)) == (
            b'foo' * 100)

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
        groups = sorted((sorted(group) for group in groups), key=len)
        assert groups == [['baz'], ['bar', 'foo']]

    def test_group_co_subscribed__topic_without_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'client1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 2})
        subscriptions = {'client1': ['foo', 'bar', 'baz']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)
        assert sorted(groups) == [2, 4]
        assert [sorted(group) for group in groups[4]] == [['bar', 'foo']]
        assert [sorted(group) for group in groups[2]] == [['baz']]

    def test_get_copartitioned_groups__ignores_missing(self, *, assignor):
        cluster = new_cluster({'foo': 4})
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'client1': ['foo', 'missing']})
        assert sorted(groups) == [4]
        assert [sorted(group) for group in groups[4]] == [['foo']]

    def test_get_copartitioned_groups__not_co_subscribed(self, *, assignor):
        # same number of partitions, but different subscribers, so the
        # topics must not be treated as copartitioned.
        cluster = new_cluster({'foo': 4, 'bar': 4})
        subscriptions = {'client1': ['foo'], 'client2': ['bar']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)
        assert sorted(sorted(group) for group in groups[4]) == [
            ['bar'], ['foo']]

    def test_perform_assignment(self, *, assignor, table_manager):
        member_metadata = {
            'client1': new_member_metadata('http://a:8000', ['foo']),
            'client2': new_member_metadata('http://b:8000', ['foo']),
        }
        cluster = new_cluster({'foo': 4})
        assignments = assignor._perform_assignment(cluster, member_metadata)

        assert set(assignments) == {'client1', 'client2'}
        actives = defaultdict(list)
        for member_id, member_assignment in assignments.items():
            assert member_assignment.assignment == sorted(
                member_assignment.assignment)
            for topic, partitions in member_assignment.assignment:
                actives[topic].extend(partitions)
            assignment = assignment_of(assignor, member_assignment)
            assert not assignment.standbys['foo']
        assert sorted(actives['foo']) == [0, 1, 2, 3]

        assert assignor._member_urls == {
            'client1': 'http://a:8000',
            'client2': 'http://b:8000',
        }

    def test_perform_assignment__topic_groups(self, *, assignor,
                                              table_manager):
        member_metadata = {
            'client1': new_member_metadata(
                'http://a:8000', ['foo', 'bar', 'baz']),
        }
        cluster = new_cluster({'foo': 4, 'bar': 4, 'baz': 2})
        assignments = assignor._perform_assignment(cluster, member_metadata)
        metadata = ClientMetadata.loads(
            assignor._decompress(assignments['client1'].user_data))
        # groups are numbered by ascending partition count, and
        # copartitioned topics share a group.
        assert metadata.topic_groups['baz'] == 0
        assert metadata.topic_groups['foo'] == 1
        assert metadata.topic_groups['bar'] == 1

    def test_perform_assignment__standbys(self, *, assignor, table_manager):
        assignor.replicas = 1
        table_manager.changelog_topics = {'foo'}
        member_metadata = {
            'client1': new_member_metadata('http://a:8000', ['foo']),
            'client2': new_member_metadata('http://b:8000', ['foo']),
        }
        cluster = new_cluster({'foo': 2})
        assignments = assignor._perform_assignment(cluster, member_metadata)
        standbys = []
        for member_assignment in assignments.values():
            assignment = assignment_of(assignor, member_assignment)
            assert len(assignment.actives['foo']) == 1
            assert len(assignment.standbys['foo']) == 1
            assert not set(assignment.actives['foo']).intersection(
                assignment.standbys['foo'])
            standbys.extend(assignment.standbys['foo'])
            # changelog standbys are part of the kafka protocol assignment.
            assert member_assignment.assignment == sorted(
                assignment.kafka_protocol_assignment(table_manager))
        assert sorted(standbys) == [0, 1]

    def test_perform_assignment__changelog_distribution(self, *, assignor,
                                                        table_manager):
        table_manager.changelog_topics = {'foo-changelog'}
        member_metadata = {
            'client1': new_member_metadata(
                'http://a:8000', ['foo', 'foo-changelog']),
        }
        cluster = new_cluster({'foo': 2, 'foo-changelog': 2})
        assignments = assignor._perform_assignment(cluster, member_metadata)
        metadata = ClientMetadata.loads(
            assignor._decompress(assignments['client1'].user_data))
        assert sorted(
            metadata.changelog_distribution['http://a:8000']) == [
                'foo-changelog']
        assert sorted(
            metadata.changelog_distribution[
                'http://a:8000']['foo-changelog']) == [0, 1]

    def test_perform_assignment__partial_subscription(self, *, assignor,
                                                      table_manager):
        member_metadata = {
            'client1': new_member_metadata('http://a:8000', ['foo', 'bar']),
            'client2': new_member_metadata('http://b:8000', ['bar']),
        }
        cluster = new_cluster({'foo': 2, 'bar': 2})
        assignments = assignor._perform_assignment(cluster, member_metadata)
        client1 = assignment_of(assignor, assignments['client1'])
        client2 = assignment_of(assignor, assignments['client2'])
        # only client1 subscribes to foo, so it must get all its partitions.
        assert sorted(client1.actives['foo']) == [0, 1]
        assert 'foo' not in client2.actives
        bar_actives = sorted(
            client1.actives.get('bar', []) + client2.actives.get('bar', []))
        assert bar_actives == [0, 1]

    def test_global_table_standby_assignments(self, *, assignor,
                                              table_manager):
        table = Mock(name='table')
        table.is_global = True
        table._changelog_topic_name.return_value = 'foo-changelog'
        local_table = Mock(name='local_table')
        local_table.is_global = False
        local_table._changelog_topic_name.return_value = 'bar-changelog'
        table_manager.data = {'foo': table, 'bar': local_table}

        assignments = {
            'client1': ClientAssignment(
                actives={'foo-changelog': [0], 'bar-changelog': [0]},
                standbys={},
            ),
            'client2': ClientAssignment(
                actives={'foo-changelog': [1], 'bar-changelog': [1]},
                standbys={},
            ),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {'foo-changelog': 2, 'bar-changelog': 2})
        assert res['client1'].standbys == {'foo-changelog': [1]}
        assert res['client2'].standbys == {'foo-changelog': [0]}

    def test_assign__uses_tracer_when_available(self, *, assignor, app):
        assignor._assign = Mock(name='_assign')
        cluster = Mock(name='cluster')
        member_metadata = {}
        app.tracer = None
        assert assignor.assign(cluster, member_metadata) is (
            assignor._assign.return_value)
        assignor._assign.assert_called_once_with(cluster, member_metadata)

        assignor._trace_assign = Mock(name='_trace_assign')
        app.tracer = Mock(name='tracer')
        assert assignor.assign(cluster, member_metadata) is (
            assignor._trace_assign.return_value)

    def test_trace_assign(self, *, assignor, app):
        app.tracer = MagicMock(name='tracer')
        assignor._assign = Mock(name='_assign')
        cluster = Mock(name='cluster')
        assert assignor._trace_assign(cluster, {}) is (
            assignor._assign.return_value)
        span = app.tracer.get_tracer.return_value.start_span.return_value
        span.set_tag.assert_any_call(
            'assignment', assignor._assign.return_value)

    def test_assign__sensors_completed(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(name='_perform_assignment')
        cluster = Mock(name='cluster')
        res = assignor._assign(cluster, {})
        assert res is assignor._perform_assignment.return_value
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)

    def test_assign__sensors_error(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=exc)
        # the error is reported to sensors and swallowed, after which
        # ``return assignment`` fails since no assignment was produced.
        with pytest.raises(UnboundLocalError):
            assignor._assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)
        app.sensors.on_assignment_completed.assert_not_called()

    def test_assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor._assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_not_called()
