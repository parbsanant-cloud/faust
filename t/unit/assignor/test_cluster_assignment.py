import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def metadata(actives=None, standbys=None):
    return ClientMetadata(
        assignment=ClientAssignment(
            actives=actives if actives is not None else {},
            standbys=standbys if standbys is not None else {},
        ),
        url='http://foo:8080',
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_constructor_defaults(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}

    def test_add_client(self, *, cluster):
        client_metadata = metadata(actives={'foo': [0]})
        cluster.add_client('c1', ['foo', 'bar'], client_metadata)
        assert cluster.subscriptions['c1'] == ['foo', 'bar']
        assert cluster.assignments['c1'] is client_metadata.assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']
        cluster.add_client('c1', subscription, metadata())
        subscription.append('bar')
        assert cluster.subscriptions['c1'] == ['foo']

    def test_add_client__replaces_existing(self, *, cluster):
        cluster.add_client('c1', ['foo'], metadata(actives={'foo': [0]}))
        cluster.add_client('c1', ['bar'], metadata(actives={'bar': [1]}))
        assert cluster.subscriptions == {'c1': ['bar']}
        assert cluster.assignments['c1'].actives == {'bar': [1]}

    def test_topics(self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], metadata())
        cluster.add_client('c2', ['bar', 'baz'], metadata())
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_topics__no_clients(self, *, cluster):
        assert cluster.topics() == set()

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client(
            'c1', ['foo', 'bar'],
            metadata(actives={'foo': [0], 'bar': [0]},
                     standbys={'foo': [1], 'bar': [1]}))
        cluster.add_client(
            'c2', ['foo', 'bar'],
            metadata(actives={'foo': [1], 'bar': [1]}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'c1', 'c2'}
        assert assignments['c1'].actives == {0}
        assert assignments['c1'].standbys == {1}
        assert assignments['c1'].topics == {'foo', 'bar'}
        assert assignments['c2'].actives == {1}
        assert assignments['c2'].standbys == set()

    def test_copartitioned_assignments__only_fully_subscribed(
            self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], metadata())
        cluster.add_client('c2', ['foo'], metadata())
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'c1'}

    def test_copartitioned_assignments__superset_subscription(
            self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar', 'baz'], metadata())
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'c1'}

    def test_copartitioned_assignments__no_topics(self, *, cluster):
        cluster.add_client('c1', ['foo'], metadata(actives={'foo': [0]}))
        assignments = cluster.copartitioned_assignments(set())
        assert set(assignments) == {'c1'}
        assert assignments['c1'].actives == set()

    def test_roundtrip(self, *, cluster):
        cluster.add_client('c1', ['foo'], metadata(actives={'foo': [0, 1]}))
        restored = ClusterAssignment.loads(cluster.dumps())
        assert restored.subscriptions == {'c1': ['foo']}
        assert restored.assignments['c1'].actives == {'foo': [0, 1]}
