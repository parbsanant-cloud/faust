import pytest
from faust.assignor.client_assignment import (
    ClientAssignment,
    ClientMetadata,
)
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

    @pytest.fixture
    def cluster(self):
        return ClusterAssignment()

    def test_post_init__defaults(self, *, cluster):
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}
        assert cluster.topics() == set()

    def test_post_init__explicit_none(self):
        cluster = ClusterAssignment(subscriptions=None, assignments=None)
        assert cluster.subscriptions == {}
        assert cluster.assignments == {}

    def test_post_init__keeps_arguments(self):
        assignment = ClientAssignment(actives={'foo': [0]}, standbys={})
        cluster = ClusterAssignment(
            subscriptions={'cli': ['foo']},
            assignments={'cli': assignment},
        )
        assert cluster.subscriptions == {'cli': ['foo']}
        assert cluster.assignments == {'cli': assignment}

    def test_add_client(self, *, cluster):
        metadata = new_metadata('localhost:1', actives={'foo': [0]})
        cluster.add_client('cli1', ['foo', 'bar'], metadata)
        assert cluster.subscriptions['cli1'] == ['foo', 'bar']
        assert cluster.assignments['cli1'] is metadata.assignment

    def test_add_client__copies_subscription(self, *, cluster):
        subscription = ['foo']
        cluster.add_client('cli1', subscription, new_metadata('localhost:1'))
        subscription.append('bar')
        assert cluster.subscriptions['cli1'] == ['foo']

    def test_add_client__replaces_existing(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata('localhost:1'))
        metadata = new_metadata('localhost:1', actives={'bar': [0]})
        cluster.add_client('cli1', ['bar'], metadata)
        assert cluster.subscriptions == {'cli1': ['bar']}
        assert cluster.assignments == {'cli1': metadata.assignment}

    def test_topics(self, *, cluster):
        cluster.add_client('cli1', ['foo', 'bar'], new_metadata('localhost:1'))
        cluster.add_client('cli2', ['bar', 'baz'], new_metadata('localhost:2'))
        assert cluster.topics() == {'foo', 'bar', 'baz'}

    def test_copartitioned_assignments__no_clients(self, *, cluster):
        assert cluster.copartitioned_assignments({'foo'}) == {}

    def test_copartitioned_assignments(self, *, cluster):
        cluster.add_client('cli1', ['foo', 'bar'], new_metadata(
            'localhost:1',
            actives={'foo': [0], 'bar': [0]},
            standbys={'foo': [1], 'bar': [1]},
        ))
        cluster.add_client('cli2', ['foo', 'bar'], new_metadata(
            'localhost:2',
            actives={'foo': [1], 'bar': [1]},
            standbys={'foo': [0], 'bar': [0]},
        ))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'cli1', 'cli2'}
        assert assignments['cli1'].actives == {0}
        assert assignments['cli1'].standbys == {1}
        assert assignments['cli2'].actives == {1}
        assert assignments['cli2'].standbys == {0}
        assert assignments['cli1'].topics == {'foo', 'bar'}

    def test_copartitioned_assignments__partial_subscription(self, *, cluster):
        # cli2 does not subscribe to all copartitioned topics,
        # and is therefore excluded.
        cluster.add_client('cli1', ['foo', 'bar'], new_metadata(
            'localhost:1', actives={'foo': [0], 'bar': [0]}))
        cluster.add_client('cli2', ['foo'], new_metadata(
            'localhost:2', actives={'foo': [1]}))
        assignments = cluster.copartitioned_assignments({'foo', 'bar'})
        assert set(assignments) == {'cli1'}

        assignments = cluster.copartitioned_assignments({'foo'})
        assert set(assignments) == {'cli1', 'cli2'}
        assert assignments['cli2'].actives == {1}

    def test_copartitioned_assignments__unsubscribed_topic(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata(
            'localhost:1', actives={'foo': [0]}))
        assert cluster.copartitioned_assignments({'baz'}) == {}

    def test_copartitioned_assignments__no_assignment(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata('localhost:1'))
        assignments = cluster.copartitioned_assignments({'foo'})
        assert assignments['cli1'].actives == set()
        assert assignments['cli1'].standbys == set()
        assert assignments['cli1'].topics == {'foo'}

    def test_copartitioned_assignments__standby_is_validated(self, *,
                                                             cluster):
        cluster.add_client('cli1', ['foo'], new_metadata(
            'localhost:1', actives={'foo': [0, 1]}, standbys={'foo': [1, 2]}))
        assignments = cluster.copartitioned_assignments({'foo'})
        assert assignments['cli1'].actives == {0, 1}
        assert assignments['cli1'].standbys == {2}

    def test_copartitioned_assignments__empty_topic_set(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata(
            'localhost:1', actives={'foo': [0]}))
        assignments = cluster.copartitioned_assignments(set())
        assert set(assignments) == {'cli1'}
        assert assignments['cli1'].actives == set()
        assert assignments['cli1'].topics == set()

    def test_roundtrip__serialization(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata(
            'localhost:1', actives={'foo': [0]}, standbys={'foo': [1]}))
        cluster.add_client('cli2', ['foo', 'bar'], new_metadata(
            'localhost:2', actives={'foo': [1]}))
        restored = ClusterAssignment.loads(cluster.dumps())
        assert isinstance(restored, ClusterAssignment)
        assert restored == cluster
        assert restored.subscriptions == {
            'cli1': ['foo'], 'cli2': ['foo', 'bar'],
        }
        assert isinstance(restored.assignments['cli1'], ClientAssignment)
        assert restored.assignments['cli1'].actives == {'foo': [0]}
        assert restored.assignments['cli1'].standbys == {'foo': [1]}
        assert restored.topics() == {'foo', 'bar'}

    def test_roundtrip__serialization_empty(self, *, cluster):
        restored = ClusterAssignment.loads(cluster.dumps())
        assert restored.subscriptions == {}
        assert restored.assignments == {}

    def test_roundtrip__from_data(self, *, cluster):
        cluster.add_client('cli1', ['foo'], new_metadata(
            'localhost:1', actives={'foo': [0]}))
        restored = ClusterAssignment.from_data(cluster.asdict())
        assert restored == cluster
