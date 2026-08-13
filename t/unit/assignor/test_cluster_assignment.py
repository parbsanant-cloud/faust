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

    def test_topics(self, *, cluster):
        cluster.add_client(
            'client1', ['foo', 'bar'],
            new_metadata(ClientAssignment(actives={}, standbys={})))
        cluster.add_client(
            'client2', ['bar', 'baz'],
            new_metadata(ClientAssignment(actives={}, standbys={})))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(
            ClientAssignment(
                actives={'foo': [0, 1], 'bar': [0, 1]},
                standbys={'foo': [2], 'bar': [2]},
            )))
        # client2 only subscribes to one of the copartitioned topics,
        # so it must not be assigned partitions for the group.
        cluster.add_client('client2', ['bar'], new_metadata(
            ClientAssignment(actives={'bar': [2]}, standbys={})))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}
        assert assignments['client1'].actives == {0, 1}
        assert assignments['client1'].standbys == {2}
        assert assignments['client1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__superset_subscription(self, *,
                                                              cluster):
        cluster.add_client('client1', ['foo', 'bar', 'baz'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}
        assert assignments['client1'].actives == {0}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))
        assert cluster.copartitioned_assignments({'xuz'}) == {}

    def test_roundtrip(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})))
        restored = ClusterAssignment.loads(
            cluster.dumps(), serializer='json')
        assert restored.subscriptions == {'client1': ['foo']}
        assert restored.assignments['client1'].actives == {'foo': [0]}
        assert restored.assignments['client1'].standbys == {'foo': [1]}
