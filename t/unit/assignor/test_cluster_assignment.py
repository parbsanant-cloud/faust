import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def new_metadata(url, actives=None, standbys=None):
    return ClientMetadata(
        assignment=ClientAssignment(
            actives=actives if actives is not None else {},
            standbys=standbys if standbys is not None else {},
        ),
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

    def test_add_client(self, *, cluster):
        metadata = new_metadata('http://a:8000', actives={'foo': [0]})
        cluster.add_client('client1', ['foo', 'bar'], metadata)
        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] is metadata.assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']
        cluster.add_client('client1', subscription,
                           new_metadata('http://a:8000'))
        subscription.append('bar')
        assert cluster.subscriptions['client1'] == ['foo']

    def test_topics(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'],
                           new_metadata('http://a:8000'))
        cluster.add_client('client2', ['bar', 'baz'],
                           new_metadata('http://b:8000'))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_topics__no_clients(self, *, cluster):
        assert cluster.topics() == set()

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client(
            'client1', ['foo', 'bar'],
            new_metadata('http://a:8000',
                         actives={'foo': [0], 'bar': [0]},
                         standbys={'foo': [1], 'bar': [1]}))
        cluster.add_client(
            'client2', ['foo', 'bar', 'baz'],
            new_metadata('http://b:8000',
                         actives={'foo': [1], 'bar': [1]},
                         standbys={'foo': [0], 'bar': [0]}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1', 'client2'}
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        assert assignments['client1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__excludes_partial_subscribers(
            self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'],
                           new_metadata('http://a:8000',
                                        actives={'foo': [0], 'bar': [0]}))
        cluster.add_client('client2', ['foo'],
                           new_metadata('http://b:8000',
                                        actives={'foo': [1]}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'client1'}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata('http://a:8000'))
        assert cluster.copartitioned_assignments({'baz'}) == {}

    def test_roundtrip(self, *, cluster):
        cluster.add_client('client1', ['foo'],
                           new_metadata('http://a:8000',
                                        actives={'foo': [0]},
                                        standbys={'foo': [1]}))
        restored = ClusterAssignment.loads(cluster.dumps())
        assert restored.subscriptions == {'client1': ['foo']}
        assert restored.assignments['client1'].actives == {'foo': [0]}
        assert restored.assignments['client1'].standbys == {'foo': [1]}
