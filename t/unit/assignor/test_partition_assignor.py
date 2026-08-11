from typing import List, Mapping, Set

import pytest
from kafka.cluster import ClusterMetadata
from kafka.coordinator.protocol import ConsumerProtocolMemberMetadata
from mode.utils.mocks import MagicMock, Mock

from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.partition_assignor import PartitionAssignor
from faust.types import TP


def cluster_metadata(
        partitions_by_topic: Mapping[str, int]) -> ClusterMetadata:
    def partitions_for_topic(topic: str) -> Set[int]:
        num_partitions = partitions_by_topic.get(topic)
        if not num_partitions:
            return None
        return set(range(num_partitions))

    return Mock(
        name='cluster',
        autospec=ClusterMetadata,
        partitions_for_topic=Mock(side_effect=partitions_for_topic),
    )


def member_metadata(subscription: List[str],
                    *,
                    url: str,
                    assignment: ClientAssignment = None,
                    version: int = 4) -> ConsumerProtocolMemberMetadata:
    metadata = ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url=url,
        changelog_distribution={},
        topic_groups={},
    )
    return ConsumerProtocolMemberMetadata(
        version, list(subscription), metadata.dumps())


def table_manager(*, changelog_topics: Set[str] = None, data=None) -> Mock:
    return Mock(
        name='table_manager',
        changelog_topics=changelog_topics or set(),
        data=data if data is not None else {},
    )


def global_table(changelog_topic_name: str) -> Mock:
    return Mock(
        name='global_table',
        is_global=True,
        _changelog_topic_name=Mock(return_value=changelog_topic_name),
    )


class test_PartitionAssignor:

    @pytest.fixture()
    def url(self, *, app):
        return str(app.conf.canonical_url)

    @pytest.fixture()
    def assignor(self, *, app):
        assignor = PartitionAssignor(app, replicas=1)
        assignor._table_manager = table_manager()
        return assignor

    def test_group_co_subscribed(self, *, assignor):
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo', 'bar'],
            'client3': ['baz'],
        }

        groups = assignor._group_co_subscribed(
            {'foo', 'bar', 'baz'}, subscriptions)

        assert sorted(sorted(group) for group in groups) == [
            ['bar', 'foo'],
            ['baz'],
        ]

    def test_group_co_subscribed__all_co_subscribed(self, *, assignor):
        subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['foo', 'bar'],
        }

        groups = list(assignor._group_co_subscribed(
            {'foo', 'bar'}, subscriptions))

        assert groups == [{'foo', 'bar'}]

    def test_group_co_subscribed__no_subscribers(self, *, assignor):
        with pytest.raises(AssertionError):
            assignor._group_co_subscribed({'foo'}, {'client1': ['bar']})

    def test_get_copartitioned_groups(self, *, assignor):
        cluster = cluster_metadata({'foo': 3, 'bar': 3, 'baz': 6})
        subscriptions = {
            'client1': ['foo', 'bar', 'baz'],
            'client2': ['foo', 'bar', 'baz'],
        }

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar', 'baz'}, cluster, subscriptions)

        assert {
            num_partitions: [set(topics) for topics in topic_groups]
            for num_partitions, topic_groups in groups.items()
        } == {
            3: [{'foo', 'bar'}],
            6: [{'baz'}],
        }

    def test_get_copartitioned_groups__separates_subscriptions(
            self, *, assignor):
        cluster = cluster_metadata({'foo': 3, 'bar': 3})
        subscriptions = {
            'client1': ['foo'],
            'client2': ['foo', 'bar'],
        }

        groups = assignor._get_copartitioned_groups(
            {'foo', 'bar'}, cluster, subscriptions)

        topic_groups = [set(topics) for topics in groups[3]]
        assert sorted(sorted(topics) for topics in topic_groups) == [
            ['bar'], ['foo'],
        ]

    def test_get_copartitioned_groups__missing_topic(self, *, assignor):
        cluster = cluster_metadata({'foo': 3})
        subscriptions = {'client1': ['foo', 'missing']}

        groups = assignor._get_copartitioned_groups(
            {'foo', 'missing'}, cluster, subscriptions)

        assert list(groups) == [3]
        assert [set(topics) for topics in groups[3]] == [{'foo'}]

    def test_perform_assignment__missing_topic(self, *, assignor, url):
        cluster = cluster_metadata({'foo': 3})
        assignments = assignor._perform_assignment(cluster, {
            'client1': member_metadata(['foo', 'missing'], url=url),
        })

        assignment = self._client_assignment(assignor, assignments['client1'])
        assert 'missing' not in assignment.actives
        assert 'missing' not in assignment.standbys
        assert sorted(assignment.actives['foo']) == [0, 1, 2]

    def test_perform_assignment(self, *, assignor, url):
        cluster = cluster_metadata({'foo': 6, 'bar': 6})
        members = {
            'client1': member_metadata(['foo', 'bar'], url=url),
            'client2': member_metadata(['foo', 'bar'], url=url),
            'client3': member_metadata(['foo', 'bar'], url=url),
        }

        protocol_assignments = assignor._perform_assignment(cluster, members)
        assignments = {
            client: self._client_assignment(assignor, protocol_assignment)
            for client, protocol_assignment in protocol_assignments.items()
        }

        assert set(assignments) == set(members)

        for topic in ('foo', 'bar'):
            owners = [
                (client, partition)
                for client, assignment in assignments.items()
                for partition in assignment.actives[topic]
            ]
            assert sorted(partition for _, partition in owners) == list(
                range(6))

        for client, assignment in assignments.items():
            # co-partitioned topics assign the same partitions to same client
            assert set(assignment.actives['foo']) == set(
                assignment.actives['bar'])
            assert set(assignment.standbys['foo']) == set(
                assignment.standbys['bar'])
            # standbys never overlap with the actives of the same client
            assert not set(assignment.actives['foo']) & set(
                assignment.standbys['foo'])
            # replicas=1: one standby for every active partition
            assert len(assignment.standbys['foo']) == len(
                assignment.actives['foo'])

        for topic in ('foo', 'bar'):
            standby_count = sum(
                len(assignment.standbys[topic])
                for assignment in assignments.values()
            )
            assert standby_count == 6 * assignor.replicas

    def test_assign__protocol_roundtrip(self, *, app, assignor, url):
        cluster = cluster_metadata({'foo': 6, 'bar': 6})
        members = {
            'client1': member_metadata(['foo', 'bar'], url=url),
            'client2': member_metadata(['foo', 'bar'], url=url),
        }

        protocol_assignments = assignor.assign(cluster, members)

        for protocol_assignment in protocol_assignments.values():
            member = PartitionAssignor(app, replicas=1)
            member._table_manager = table_manager()
            member.on_assignment(protocol_assignment)

            assert sorted(member._assignment.kafka_protocol_assignment(
                member._table_manager)) == sorted(
                    protocol_assignment.assignment)
            assert member._active_tps == member._assignment.active_tps
            assert member._standby_tps == member._assignment.standby_tps
            assert member._topic_groups == {'foo': 0, 'bar': 0}

    def test_assign__traced(self, *, app, assignor, url):
        app.tracer = MagicMock(name='tracer')
        cluster = cluster_metadata({'foo': 3})
        members = {'client1': member_metadata(['foo'], url=url)}

        assignments = assignor.assign(cluster, members)

        assert set(assignments) == {'client1'}
        app.tracer.get_tracer.assert_called_once_with('_faust')

    def test_global_table_standby_assignments(self, *, assignor):
        changelog = 'testid-table-changelog'
        assignor._table_manager = table_manager(
            changelog_topics={changelog},
            data={'table': global_table(changelog)},
        )
        assignments = {
            'client1': ClientAssignment(
                actives={changelog: [0, 1]}, standbys={}),
            'client2': ClientAssignment(
                actives={changelog: [2]}, standbys={}),
            'client3': ClientAssignment(actives={}, standbys={}),
        }

        res = assignor._global_table_standby_assignments(
            assignments, {changelog: 3})

        assert sorted(res['client1'].standbys[changelog]) == [2]
        assert sorted(res['client2'].standbys[changelog]) == [0, 1]
        assert sorted(res['client3'].standbys[changelog]) == [0, 1, 2]

    def test_global_table_standby_assignments__not_global(self, *, assignor):
        changelog = 'testid-table-changelog'
        table = global_table(changelog)
        table.is_global = False
        assignor._table_manager = table_manager(
            changelog_topics={changelog}, data={'table': table})
        assignments = {
            'client1': ClientAssignment(
                actives={changelog: [0]}, standbys={}),
        }

        res = assignor._global_table_standby_assignments(
            assignments, {changelog: 3})

        assert res['client1'].standbys == {}

    def test_is_active__is_standby(self, *, app, assignor, url):
        cluster = cluster_metadata({'foo': 4})
        members = {'client1': member_metadata(['foo'], url=url)}
        protocol_assignment = assignor.assign(cluster, members)['client1']

        assignor.on_assignment(protocol_assignment)

        assert assignor.assigned_actives() == {
            TP('foo', partition) for partition in range(4)}
        assert assignor.assigned_standbys() == set()
        for partition in range(4):
            assert assignor.is_active(TP('foo', partition))
            assert not assignor.is_standby(TP('foo', partition))
        assert not assignor.is_active(TP('foo', 4))
        assert not assignor.is_active(TP('bar', 0))

    def test_is_standby(self, *, assignor):
        assignor._assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'foo': [1]})
        assignor._active_tps = assignor._assignment.active_tps
        assignor._standby_tps = assignor._assignment.standby_tps

        assert assignor.assigned_actives() == {TP('foo', 0)}
        assert assignor.assigned_standbys() == {TP('foo', 1)}
        assert assignor.is_standby(TP('foo', 1))
        assert not assignor.is_standby(TP('foo', 0))
        assert not assignor.is_active(TP('foo', 1))

    def test_group_for_topic(self, *, assignor, url):
        cluster = cluster_metadata({'foo': 3, 'baz': 6})
        members = {'client1': member_metadata(['foo', 'baz'], url=url)}

        assignor.on_assignment(assignor.assign(cluster, members)['client1'])

        assert assignor.group_for_topic('foo') == 0
        assert assignor.group_for_topic('baz') == 1

    def _client_assignment(self, assignor, protocol_assignment):
        metadata = ClientMetadata.loads(
            assignor._decompress(protocol_assignment.user_data))
        return metadata.assignment
