import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def new_metadata(assignment: ClientAssignment,
                 url: str = 'http://foo:8000') -> ClientMetadata:
    return ClientMetadata(
        assignment=assignment,
        url=url,
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_defaults_are_not_none(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}

    def test_topics(self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], new_metadata(
            ClientAssignment(actives={}, standbys={})))
        cluster.add_client('c2', ['bar', 'baz'], new_metadata(
            ClientAssignment(actives={}, standbys={})))

        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})

        cluster.add_client('c1', ['foo'], new_metadata(assignment))

        assert cluster.subscriptions['c1'] == ['foo']
        assert cluster.assignments['c1'] is assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']

        cluster.add_client('c1', subscription, new_metadata(
            ClientAssignment(actives={}, standbys={})))
        subscription.append('bar')

        assert cluster.subscriptions['c1'] == ['foo']

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], new_metadata(
            ClientAssignment(
                actives={'foo': [0], 'bar': [0]},
                standbys={'foo': [1], 'bar': [1]},
            )))
        cluster.add_client('c2', ['foo', 'bar'], new_metadata(
            ClientAssignment(
                actives={'foo': [1], 'bar': [1]},
                standbys={'foo': [0], 'bar': [0]},
            )))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'c1', 'c2'}
        assert assignments['c1'].actives == {0}
        assert assignments['c1'].standbys == {1}
        assert assignments['c2'].actives == {1}
        assert assignments['c2'].standbys == {0}
        assert assignments['c1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__only_fully_subscribed_clients(
            self, *, cluster):
        cluster.add_client('c1', ['foo', 'bar'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))
        cluster.add_client('c2', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [1]}, standbys={})))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'c1'}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('c1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))

        assert cluster.copartitioned_assignments({'xuz'}) == {}

    def test_roundtrip(self, *, cluster):
        cluster.add_client('c1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})))

        restored = ClusterAssignment.loads(cluster.dumps())

        assert restored.subscriptions == {'c1': ['foo']}
        assert restored.assignments['c1'].actives == {'foo': [0]}
        assert restored.assignments['c1'].standbys == {'foo': [1]}
