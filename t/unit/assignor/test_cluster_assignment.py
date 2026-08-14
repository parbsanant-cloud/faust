import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
    CopartitionedAssignment,
)
from faust.assignor.cluster_assignment import ClusterAssignment


def metadata(assignment, url='http://localhost:6066'):
    return ClientMetadata(
        assignment=assignment,
        url=url,
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_defaults_to_empty_mappings(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}
        assert cluster.topics() == set()

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        cluster.add_client('client1', ['foo', 'bar'], metadata(assignment))
        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] == assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']
        cluster.add_client(
            'client1', subscription,
            metadata(ClientAssignment(actives={}, standbys={})))
        subscription.append('bar')
        assert cluster.subscriptions['client1'] == ['foo']

    def test_add_client__replaces_existing(self, *, cluster):
        first = ClientAssignment(actives={'foo': [0]}, standbys={})
        second = ClientAssignment(actives={'foo': [1]}, standbys={})
        cluster.add_client('client1', ['foo'], metadata(first))
        cluster.add_client('client1', ['foo', 'bar'], metadata(second))
        assert cluster.assignments['client1'] == second
        assert cluster.subscriptions['client1'] == ['foo', 'bar']

    def test_topics__union_of_subscriptions(self, *, cluster):
        empty = ClientAssignment(actives={}, standbys={})
        cluster.add_client('client1', ['foo', 'bar'], metadata(empty))
        cluster.add_client('client2', ['bar', 'baz'], metadata(empty))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], metadata(
            ClientAssignment(
                actives={'foo': [0], 'bar': [0]},
                standbys={'foo': [1], 'bar': [1]})))
        cluster.add_client('client2', ['foo', 'bar'], metadata(
            ClientAssignment(
                actives={'foo': [1], 'bar': [1]},
                standbys={'foo': [0], 'bar': [0]})))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1', 'client2'}
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        for assignment in assignments.values():
            assert assignment.topics == {'foo', 'bar'}

    def test_copartitioned_assignments__skips_partial_subscribers(self, *,
                                                                  cluster):
        cluster.add_client('client1', ['foo', 'bar'], metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))
        cluster.add_client('client2', ['foo'], metadata(
            ClientAssignment(actives={'foo': [1]}, standbys={})))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}

        # both clients subscribe to foo alone
        assert set(cluster.copartitioned_assignments({'foo'})) == {
            'client1', 'client2'}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], metadata(
            ClientAssignment(actives={}, standbys={})))
        assert cluster.copartitioned_assignments({'missing'}) == {}

    def test_copartitioned_assignments__returns_fresh_objects(self, *,
                                                              cluster):
        cluster.add_client('client1', ['foo'], metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))
        first = cluster.copartitioned_assignments({'foo'})['client1']
        first.assign_partition(9, active=True)
        second = cluster.copartitioned_assignments({'foo'})['client1']
        assert second.actives == {0}
        assert isinstance(second, CopartitionedAssignment)

    def test_serialization_roundtrip(self, *, cluster):
        cluster.add_client('client1', ['foo'], metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})))
        restored = ClusterAssignment.loads(cluster.dumps())
        assert restored.subscriptions == cluster.subscriptions
        assert restored.topics() == {'foo'}
        assert isinstance(restored.assignments['client1'], ClientAssignment)
        assert restored.assignments['client1'].actives == {'foo': [0]}
