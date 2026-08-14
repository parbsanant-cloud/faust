import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def metadata(actives=None, standbys=None, url='http://localhost:6066'):
    return ClientMetadata(
        assignment=ClientAssignment(
            actives=actives or {}, standbys=standbys or {}),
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

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})

        cluster.add_client('c1', ['foo', 'bar'], ClientMetadata(
            assignment=assignment,
            url='http://localhost:6066',
            changelog_distribution={},
        ))

        assert cluster.subscriptions['c1'] == ['foo', 'bar']
        assert cluster.assignments['c1'] is assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']

        cluster.add_client('c1', subscription, metadata())
        subscription.append('bar')

        assert cluster.subscriptions['c1'] == ['foo']

    def test_topics(self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], metadata())
        cluster.add_client('c2', ['bar', 'baz'], metadata())

        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_topics__no_clients(self, *, cluster):
        assert cluster.topics() == set()

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], metadata(
            actives={'foo': [0], 'bar': [0]},
            standbys={'foo': [1], 'bar': [1]},
        ))
        cluster.add_client('c2', ['foo', 'bar'], metadata(
            actives={'foo': [1], 'bar': [1]},
            standbys={'foo': [0], 'bar': [0]},
        ))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'c1', 'c2'}
        assert assignments['c1'].actives == {0}
        assert assignments['c1'].standbys == {1}
        assert assignments['c2'].actives == {1}
        assert assignments['c2'].standbys == {0}
        assert assignments['c1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__skips_partial_subscribers(
            self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], metadata(
            actives={'foo': [0], 'bar': [0]}))
        cluster.add_client('c2', ['foo'], metadata(actives={'foo': [1]}))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'c1'}

    def test_copartitioned_assignments__superset_subscription(
            self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar', 'baz'], metadata(
            actives={'foo': [0]}))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'c1'}
        assert assignments['c1'].actives == {0}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('c1', ['foo'], metadata(actives={'foo': [0]}))

        assert cluster.copartitioned_assignments({'bar'}) == {}

    def test_roundtrip(self, *, cluster):
        cluster.add_client('c1', ['foo'], metadata(actives={'foo': [0]}))

        restored = ClusterAssignment.loads(
            cluster.dumps(), serializer='json')

        assert restored.subscriptions == {'c1': ['foo']}
        assert restored.assignments['c1'].actives == {'foo': [0]}
