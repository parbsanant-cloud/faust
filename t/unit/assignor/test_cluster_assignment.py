import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def new_metadata(assignment: ClientAssignment,
                 url: str = 'http://localhost:6066') -> ClientMetadata:
    return ClientMetadata(
        assignment=assignment,
        url=url,
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_defaults(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}
        assert cluster.topics() == set()

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(assignment))
        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] is assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']
        cluster.add_client(
            'client1', subscription,
            new_metadata(ClientAssignment(actives={}, standbys={})))
        subscription.append('bar')
        assert cluster.subscriptions['client1'] == ['foo']

    def test_add_client__replaces_existing(self, *, cluster):
        first = ClientAssignment(actives={'foo': [0]}, standbys={})
        second = ClientAssignment(actives={'foo': [1]}, standbys={})
        cluster.add_client('client1', ['foo'], new_metadata(first))
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(second))
        assert cluster.assignments['client1'] is second
        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert len(cluster.assignments) == 1

    def test_topics__union_of_subscriptions(self, *, cluster):
        empty = ClientAssignment(actives={}, standbys={})
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(empty))
        cluster.add_client('client2', ['bar', 'baz'], new_metadata(empty))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(
            ClientAssignment(actives={'foo': [0], 'bar': [0]},
                             standbys={'foo': [1], 'bar': [1]})))
        cluster.add_client('client2', ['foo', 'bar'], new_metadata(
            ClientAssignment(actives={'foo': [1], 'bar': [1]},
                             standbys={'foo': [0], 'bar': [0]})))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1', 'client2'}
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        for assignment in assignments.values():
            assert assignment.topics == {'foo', 'bar'}

    def test_copartitioned_assignments__skips_partial_subscribers(
            self, *, cluster):
        empty = ClientAssignment(actives={}, standbys={})
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(empty))
        cluster.add_client('client2', ['foo'], new_metadata(empty))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}

    def test_copartitioned_assignments__validates_overlap(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0, 1]},
                             standbys={'foo': [1, 2]})))
        assignments = cluster.copartitioned_assignments({'foo'})
        assert assignments['client1'].actives == {0, 1}
        assert assignments['client1'].standbys == {2}

    def test_copartitioned_assignments__no_clients(self, *, cluster):
        assert cluster.copartitioned_assignments({'foo'}) == {}

    def test_round_trip_serialization(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})))
        restored = ClusterAssignment.loads(
            cluster.dumps(serializer='json'), serializer='json')
        assert restored.subscriptions == {'client1': ['foo']}
        assert restored.assignments['client1'] == \
            cluster.assignments['client1']
