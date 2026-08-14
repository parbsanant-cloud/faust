import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def new_metadata(actives, standbys, url='http://localhost:6066'):
    return ClientMetadata(
        assignment=ClientAssignment(actives=actives, standbys=standbys),
        url=url,
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture
    def cluster(self):
        return ClusterAssignment()

    def test_defaults_to_empty(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}
        assert cluster.topics() == set()

    def test_add_client(self, *, cluster):
        metadata = new_metadata({'foo': [0]}, {'foo': [1]})
        cluster.add_client('client1', ['foo', 'bar'], metadata)
        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] == metadata.assignment

    def test_topics_is_union_of_subscriptions(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata({}, {}))
        cluster.add_client('client2', ['bar', 'baz'], new_metadata({}, {}))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client(
            'client1', ['foo', 'bar'], new_metadata(
                {'foo': [0], 'bar': [0]}, {'foo': [1], 'bar': [1]}))
        cluster.add_client(
            'client2', ['foo', 'bar'], new_metadata(
                {'foo': [1], 'bar': [1]}, {'foo': [0], 'bar': [0]}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1', 'client2'}
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        assert all(assgn.topics == {'foo', 'bar'}
                   for assgn in assignments.values())

    def test_copartitioned_assignments_skips_partial_subscribers(self, *,
                                                                 cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata({}, {}))
        cluster.add_client('client2', ['foo'], new_metadata({}, {}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}

    def test_copartitioned_assignments_no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata({}, {}))
        assert cluster.copartitioned_assignments({'baz'}) == {}

    def test_roundtrip_dumps_loads(self, *, cluster):
        cluster.add_client(
            'client1', ['foo'], new_metadata({'foo': [0]}, {'foo': [1]}))
        restored = ClusterAssignment.loads(cluster.dumps())
        assert restored == cluster
        assert restored.topics() == {'foo'}
        assert restored.assignments['client1'].actives == {'foo': [0]}
