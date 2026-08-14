import pytest
from kafka.coordinator.protocol import (
    ConsumerProtocolMemberAssignment,
    ConsumerProtocolMemberMetadata,
)
from mode.utils.mocks import ContextMock, Mock
from yarl import URL

from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types.tuples import TP

TOPIC = 'foo'
CHANGELOG = 'testid-table-changelog'


def new_cluster(partitions_by_topic):
    cluster = Mock(name='cluster')
    cluster.partitions_for_topic.side_effect = (
        lambda topic: partitions_by_topic.get(topic))
    return cluster


def member_metadata(url, subscription, actives=None, standbys=None,
                    changelog_distribution=None, topic_groups=None):
    metadata = ClientMetadata(
        assignment=ClientAssignment(
            actives=actives or {},
            standbys=standbys or {},
        ),
        url=url,
        changelog_distribution=changelog_distribution or {},
        topic_groups=topic_groups or {},
    )
    return ConsumerProtocolMemberMetadata(
        PartitionAssignor(Mock(name='app')).version,
        list(subscription),
        metadata.dumps(),
    )


def loaded_metadata(assignment: ConsumerProtocolMemberAssignment
                    ) -> ClientMetadata:
    return ClientMetadata.loads(
        PartitionAssignor._decompress(assignment.user_data))


class test_PartitionAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return PartitionAssignor(app, replicas=0)

    def test_constructor(self, *, assignor, app):
        assert assignor.app is app
        assert assignor._table_manager is app.tables
        assert assignor._assignment.actives == {}
        assert assignor._assignment.standbys == {}
        assert assignor.changelog_distribution == {}
        assert assignor.replicas == 0

    def test_name_and_version(self, *, assignor):
        assert assignor.name == 'faust'
        assert assignor.version == 4

    def test_metadata(self, *, assignor, app):
        metadata = assignor.metadata({TOPIC, 'bar'})
        assert metadata.version == assignor.version
        assert sorted(metadata.subscription) == ['bar', TOPIC]
        client_metadata = ClientMetadata.loads(metadata.user_data)
        assert client_metadata.url == str(app.conf.canonical_url)
        assert client_metadata.assignment.actives == {}

    def test_changelog_distribution_setter(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:8000': {CHANGELOG: [0, 1]},
            'http://b:8000': {CHANGELOG: [2]},
        }
        assert assignor._tps_url == {
            TP(CHANGELOG, 0): 'http://a:8000',
            TP(CHANGELOG, 1): 'http://a:8000',
            TP(CHANGELOG, 2): 'http://b:8000',
        }

    def test_on_assignment(self, *, assignor, app):
        assignment = ClientAssignment(
            actives={TOPIC: [0, 1]},
            standbys={TOPIC: [2]},
        )
        distribution = {str(app.conf.canonical_url): {CHANGELOG: [0]}}
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution=distribution,
            topic_groups={TOPIC: 0},
        )
        assignor.on_assignment(ConsumerProtocolMemberAssignment(
            assignor.version,
            sorted(assignment.kafka_protocol_assignment(app.tables)),
            assignor._compress(metadata.dumps()),
        ))

        assert assignor.assigned_actives() == {TP(TOPIC, 0), TP(TOPIC, 1)}
        assert assignor.assigned_standbys() == {TP(TOPIC, 2)}
        assert assignor.is_active(TP(TOPIC, 0))
        assert not assignor.is_active(TP(TOPIC, 2))
        assert assignor.is_standby(TP(TOPIC, 2))
        assert not assignor.is_standby(TP(TOPIC, 0))
        assert assignor.group_for_topic(TOPIC) == 0
        assert assignor.changelog_distribution == distribution
        assert assignor.tables_metadata() == distribution

    def test_on_assignment__mismatching_assignment(self, *, assignor, app):
        assignment = ClientAssignment(actives={TOPIC: [0, 1]}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url=str(app.conf.canonical_url),
            changelog_distribution={},
            topic_groups={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version,
                [(TOPIC, [0])],
                assignor._compress(metadata.dumps()),
            ))

    def test_on_assignment__mismatching_url(self, *, assignor, app):
        assignment = ClientAssignment(actives={}, standbys={})
        metadata = ClientMetadata(
            assignment=assignment,
            url='http://somewhere-else:8000',
            changelog_distribution={},
            topic_groups={},
        )
        with pytest.raises(AssertionError):
            assignor.on_assignment(ConsumerProtocolMemberAssignment(
                assignor.version, [], assignor._compress(metadata.dumps())))

    def test_group_for_topic__unknown(self, *, assignor):
        with pytest.raises(KeyError):
            assignor.group_for_topic('unknown-topic')

    def test_compress_decompress(self, *, assignor):
        compressed = assignor._compress(b'foobarbazfoobarbaz')
        assert assignor._decompress(compressed) == b'foobarbazfoobarbaz'

    def test_topics_filtered(self, *, assignor):
        assert assignor._topics_filtered(
            {TOPIC: [0, 1], 'bar': [2]}, {TOPIC}) == {TOPIC: [0, 1]}

    def test_table_metadata(self, *, assignor):
        assignor.changelog_distribution = {
            'http://a:8000': {CHANGELOG: [0], 'other': [1]},
            'http://b:8000': {'other': [2]},
        }
        assert assignor.table_metadata(CHANGELOG) == {
            'http://a:8000': {CHANGELOG: [0]},
            'http://b:8000': {},
        }

    def test_key_store(self, *, assignor, app):
        assignor.changelog_distribution = {
            'http://a:8000': {CHANGELOG: [0]},
            'http://b:8000': {CHANGELOG: [1]},
        }
        app.producer.key_partition.return_value = TP(CHANGELOG, 1)
        assert assignor.key_store(CHANGELOG, b'k') == URL('http://b:8000')
        app.producer.key_partition.assert_called_once_with(CHANGELOG, b'k')

    def test_key_store__unknown_partition(self, *, assignor, app):
        app.producer.key_partition.return_value = TP(CHANGELOG, 3)
        with pytest.raises(KeyError):
            assignor.key_store(CHANGELOG, b'k')

    def test_assign__no_tracer(self, *, assignor, app):
        app.tracer = None
        assignor._assign = Mock(name='_assign')
        cluster = Mock(name='cluster')
        metadata = {}
        assert assignor.assign(cluster, metadata) is \
            assignor._assign.return_value
        assignor._assign.assert_called_once_with(cluster, metadata)

    def test_assign__with_tracer(self, *, assignor, app):
        app.tracer = Mock(name='tracer')
        span = ContextMock(name='span')
        app.tracer.get_tracer.return_value.start_span.return_value = span
        assignor._assign = Mock(name='_assign')
        cluster = Mock(name='cluster')
        metadata = {}
        assert assignor.assign(cluster, metadata) is \
            assignor._assign.return_value
        assignor._assign.assert_called_once_with(cluster, metadata)
        app.tracer.get_tracer.assert_called_once_with('_faust')
        span.set_tag.assert_any_call(
            'assignment', assignor._assign.return_value)

    def test__assign__sensors_completed(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(name='_perform_assignment')
        cluster = Mock(name='cluster')
        res = assignor._assign(cluster, {})
        assert res is assignor._perform_assignment.return_value
        app.sensors.on_assignment_start.assert_called_once_with(assignor)
        app.sensors.on_assignment_completed.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value)
        app.sensors.on_assignment_error.assert_not_called()

    def test__assign__memory_error_propagates(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=MemoryError())
        with pytest.raises(MemoryError):
            assignor._assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_not_called()

    def test__assign__error_reports_sensor(self, *, assignor, app):
        app.sensors = Mock(name='sensors')
        exc = KeyError('foo')
        assignor._perform_assignment = Mock(
            name='_perform_assignment', side_effect=exc)
        # NOTE: `assignment` is never bound when _perform_assignment raises,
        # so the sensor is notified and then the return statement raises
        # UnboundLocalError (see PR description).
        with pytest.raises(UnboundLocalError):
            assignor._assign(Mock(name='cluster'), {})
        app.sensors.on_assignment_error.assert_called_once_with(
            assignor, app.sensors.on_assignment_start.return_value, exc)

    def test__group_co_subscribed(self, *, assignor):
        subscriptions = {
            'c1': ['foo', 'bar'],
            'c2': ['foo', 'bar'],
            'c3': ['baz'],
        }
        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)
        assert sorted(sorted(group) for group in groups) == [
            ['bar', 'foo'], ['baz'],
        ]

    def test__group_co_subscribed__no_clients(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'c1': ['bar']})

    def test__get_copartitioned_groups(self, *, assignor):
        cluster = new_cluster({'foo': {0, 1}, 'bar': {0, 1}, 'baz': {0}})
        subscriptions = {'c1': ['foo', 'bar', 'baz'], 'c2': ['foo', 'baz']}
        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)

        assert set(groups) == {1, 2}
        assert [sorted(g) for g in groups[1]] == [['baz']]
        # 'bar' is only subscribed to by c1, so it is not copartitioned
        # with 'foo' even though both have two partitions.
        assert sorted(sorted(g) for g in groups[2]) == [['bar'], ['foo']]

    def test__get_copartitioned_groups__missing_topic(self, *, assignor):
        cluster = new_cluster({'foo': {0, 1}})
        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, {'c1': ['foo', 'missing']})
        assert set(groups) == {2}
        assert [sorted(g) for g in groups[2]] == [['foo']]

    def test__update_member_urls(self, *, assignor):
        assignor._update_member_urls({
            'c1': Mock(name='m1', url='http://a:8000'),
            'c2': Mock(name='m2', url='http://b:8000'),
        })
        assert assignor._member_urls == {
            'c1': 'http://a:8000',
            'c2': 'http://b:8000',
        }

    def test__perform_assignment(self, *, assignor):
        cluster = new_cluster({TOPIC: {0, 1, 2, 3}})
        member_metadatas = {
            'c1': member_metadata('http://a:8000', [TOPIC]),
            'c2': member_metadata('http://b:8000', [TOPIC]),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)

        assert set(res) == {'c1', 'c2'}
        actives = {}
        for client, member_assignment in res.items():
            assert member_assignment.version == assignor.version
            metadata = loaded_metadata(member_assignment)
            assert metadata.topic_groups == {TOPIC: 0}
            actives[client] = set(metadata.assignment.actives[TOPIC])
            assert metadata.assignment.standbys == {TOPIC: []}
            assert dict(member_assignment.assignment) == {
                TOPIC: sorted(actives[client]),
            }
        assert actives['c1'] | actives['c2'] == {0, 1, 2, 3}
        assert not actives['c1'] & actives['c2']
        assert assignor._member_urls == {
            'c1': 'http://a:8000',
            'c2': 'http://b:8000',
        }

    def test__perform_assignment__is_sticky(self, *, assignor):
        cluster = new_cluster({TOPIC: {0, 1, 2, 3}})
        member_metadatas = {
            'c1': member_metadata(
                'http://a:8000', [TOPIC], actives={TOPIC: [0, 1]}),
            'c2': member_metadata(
                'http://b:8000', [TOPIC], actives={TOPIC: [2, 3]}),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)
        assert dict(res['c1'].assignment) == {TOPIC: [0, 1]}
        assert dict(res['c2'].assignment) == {TOPIC: [2, 3]}

    def test__perform_assignment__with_standbys(self, *, assignor, app):
        assignor.replicas = 1
        cluster = new_cluster({TOPIC: {0, 1}})
        member_metadatas = {
            'c1': member_metadata('http://a:8000', [TOPIC]),
            'c2': member_metadata('http://b:8000', [TOPIC]),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)

        standbys = {}
        for client, member_assignment in res.items():
            assignment = loaded_metadata(member_assignment).assignment
            standbys[client] = set(assignment.standbys[TOPIC])
            assert standbys[client].isdisjoint(assignment.actives[TOPIC])
            # standbys are not part of the kafka protocol assignment
            # for non-changelog topics
            assert dict(member_assignment.assignment) == {
                TOPIC: sorted(assignment.actives[TOPIC]),
            }
        assert standbys['c1'] | standbys['c2'] == {0, 1}

    def test__perform_assignment__multiple_topic_groups(self, *, assignor):
        cluster = new_cluster({'foo': {0, 1}, 'bar': {0}})
        member_metadatas = {
            'c1': member_metadata('http://a:8000', ['foo', 'bar']),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)
        metadata = loaded_metadata(res['c1'])
        assert metadata.topic_groups == {'bar': 0, 'foo': 1}
        assert set(metadata.assignment.actives['foo']) == {0, 1}
        assert set(metadata.assignment.actives['bar']) == {0}

    def test__perform_assignment__unsubscribed_topic_ignored(self, *,
                                                             assignor):
        # c2 does not subscribe to 'bar', so only c1 can be assigned to it.
        cluster = new_cluster({'foo': {0, 1}, 'bar': {0, 1}})
        member_metadatas = {
            'c1': member_metadata('http://a:8000', ['foo', 'bar']),
            'c2': member_metadata('http://b:8000', ['foo']),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)
        c1 = loaded_metadata(res['c1']).assignment
        c2 = loaded_metadata(res['c2']).assignment
        assert set(c1.actives['bar']) == {0, 1}
        assert 'bar' not in c2.actives
        assert set(c1.actives['foo']) | set(c2.actives['foo']) == {0, 1}

    def test__perform_assignment__changelog_distribution(self, *, assignor,
                                                         app):
        app.tables.data['t'] = table = Mock(name='table')
        table.is_global = False
        table._changelog_topic_name.return_value = CHANGELOG
        app.tables._changelogs[CHANGELOG] = table

        cluster = new_cluster({TOPIC: {0, 1}, CHANGELOG: {0, 1}})
        member_metadatas = {
            'c1': member_metadata('http://a:8000', [TOPIC, CHANGELOG]),
            'c2': member_metadata('http://b:8000', [TOPIC, CHANGELOG]),
        }
        res = assignor._perform_assignment(cluster, member_metadatas)

        distribution = loaded_metadata(res['c1']).changelog_distribution
        assert set(distribution) == {'http://a:8000', 'http://b:8000'}
        assigned = {
            partition
            for topics in distribution.values()
            for partition in topics[CHANGELOG]
        }
        assert assigned == {0, 1}
        # only changelog topics are part of the distribution
        assert all(set(topics) == {CHANGELOG}
                   for topics in distribution.values())

    def test__global_table_standby_assignments(self, *, assignor, app):
        app.tables.data['t'] = table = Mock(name='table')
        table.is_global = True
        table._changelog_topic_name.return_value = CHANGELOG

        assignments = {
            'c1': ClientAssignment(actives={CHANGELOG: [0]}, standbys={}),
            'c2': ClientAssignment(actives={CHANGELOG: [1]}, standbys={}),
        }
        res = assignor._global_table_standby_assignments(
            assignments, {CHANGELOG: 3})

        assert sorted(res['c1'].standbys[CHANGELOG]) == [1, 2]
        assert sorted(res['c2'].standbys[CHANGELOG]) == [0, 2]

    def test_assign__then_on_assignment(self, *, assignor, app):
        app.tracer = None
        cluster = new_cluster({TOPIC: {0, 1}})
        member_metadatas = {
            'c1': member_metadata(str(app.conf.canonical_url), [TOPIC]),
        }
        res = assignor.assign(cluster, member_metadatas)
        assignor.on_assignment(res['c1'])

        assert assignor.assigned_actives() == {TP(TOPIC, 0), TP(TOPIC, 1)}
        assert not assignor.assigned_standbys()
        assert assignor.group_for_topic(TOPIC) == 0
