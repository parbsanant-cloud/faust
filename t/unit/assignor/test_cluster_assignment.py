import pytest

from faust.assignor.client_assignment import ClientAssignment, ClientMetadata
from faust.assignor.cluster_assignment import ClusterAssignment


def client_metadata(assignment: ClientAssignment = None) -> ClientMetadata:
    return ClientMetadata(
        assignment=assignment or ClientAssignment(actives={}, standbys={}),
        url='http://localhost:6066',
        changelog_distribution={},
    )


class test_ClusterAssignment:

    @pytest.fixture()
    def cluster(self):
        return ClusterAssignment()

    def test_post_init(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}

    def test_post_init__keeps_arguments(self):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        cluster = ClusterAssignment(
            subscriptions={'client1': ['foo']},
            assignments={'client1': assignment},
        )

        assert cluster.subscriptions == {'client1': ['foo']}
        assert cluster.assignments == {'client1': assignment}

    def test_topics(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], client_metadata())
        cluster.add_client('client2', ['bar', 'baz'], client_metadata())

        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_topics__empty(self, *, cluster):
        assert cluster.topics() == set()

    def test_add_client(self, *, cluster):
        assignment = ClientAssignment(
            actives={'foo': [0]}, standbys={'foo': [1]})

        cluster.add_client('client1', ['foo'], client_metadata(assignment))

        assert cluster.subscriptions['client1'] == ['foo']
        assert cluster.assignments['client1'] == assignment

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], client_metadata(
            ClientAssignment(
                actives={'foo': [0], 'bar': [0]},
                standbys={'foo': [1], 'bar': [1]},
            ),
        ))
        cluster.add_client('client2', ['foo', 'bar'], client_metadata(
            ClientAssignment(
                actives={'foo': [1], 'bar': [1]},
                standbys={'foo': [0], 'bar': [0]},
            ),
        ))
        # client3 does not subscribe to all copartitioned topics
        cluster.add_client('client3', ['foo'], client_metadata(
            ClientAssignment(actives={'foo': [2]}, standbys={}),
        ))

        assignments = cluster.copartitioned_assignments({'foo', 'bar'})

        assert sorted(assignments) == ['client1', 'client2']
        assert assignments['client1'].actives == {0}
        assert assignments['client1'].standbys == {1}
        assert assignments['client2'].actives == {1}
        assert assignments['client2'].standbys == {0}
        for assignment in assignments.values():
            assert assignment.topics == {'foo', 'bar'}

    def test_copartitioned_assignments__single_topic(self, *, cluster):
        cluster.add_client('client1', ['foo', 'bar'], client_metadata(
            ClientAssignment(actives={'foo': [0]}, standbys={}),
        ))
        cluster.add_client('client2', ['foo'], client_metadata(
            ClientAssignment(actives={'foo': [1]}, standbys={}),
        ))

        assignments = cluster.copartitioned_assignments({'foo'})

        assert sorted(assignments) == ['client1', 'client2']
        assert assignments['client1'].actives == {0}
        assert assignments['client2'].actives == {1}

    def test_copartitioned_assignments__no_subscribers(self, *, cluster):
        cluster.add_client('client1', ['foo'], client_metadata())

        assert cluster.copartitioned_assignments({'baz'}) == {}
