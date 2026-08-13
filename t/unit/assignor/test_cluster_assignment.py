import pytest
from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def new_metadata(assignment: ClientAssignment,
                 url: str = 'http://foo:6066') -> ClientMetadata:
    return ClientMetadata(
        assignment=assignment,
        url=url,
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_defaults_are_never_none(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}

    def test_topics(self, *, cluster):
        cluster.subscriptions = {
            'client1': ['foo', 'bar'],
            'client2': ['bar', 'baz'],
        }

        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})

        cluster.add_client('client1', ['foo', 'bar'], new_metadata(assignment))

        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] is assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']

        cluster.add_client('client1', subscription, new_metadata(
            ClientAssignment(actives={}, standbys={})))
        subscription.append('bar')

        assert cluster.subscriptions['client1'] == ['foo']

    def test_add_client__replaces_existing(self, *, cluster):
        first = ClientAssignment(actives={'foo': [0]}, standbys={})
        second = ClientAssignment(actives={'foo': [1]}, standbys={})

        cluster.add_client('client1', ['foo'], new_metadata(first))
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(second))

        assert cluster.subscriptions['client1'] == ['foo', 'bar']
        assert cluster.assignments['client1'] is second

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(
            ClientAssignment(
                actives={'foo': [0], 'bar': [0]},
                standbys={'foo': [1], 'bar': [1]},
            )))
        cluster.add_client('client2', ['foo', 'bar'], new_metadata(
            ClientAssignment(
                actives={'foo': [1], 'bar': [1]},
                standbys={'foo': [0], 'bar': [0]},
            )))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'client1', 'client2'}
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        assert assignments['client1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__skips_partial_subscribers(
            self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], new_metadata(
            ClientAssignment(actives={'foo': [0], 'bar': [0]}, standbys={})))
        cluster.add_client('client2', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [1]}, standbys={})))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert set(assignments) == {'client1'}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={})))

        assert cluster.copartitioned_assignments({'bar'}) == {}

    def test_roundtrip(self, *, cluster):
        cluster.add_client('client1', ['foo'], new_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={'foo': [1]})))

        restored = ClusterAssignment.loads(cluster.dumps())

        assert restored.subscriptions == {'client1': ['foo']}
        assert restored.assignments['client1'].actives == {'foo': [0]}
        assert restored.assignments['client1'].standbys == {'foo': [1]}
