from math import ceil
from typing import Mapping, Sequence, Set
import pytest
from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor

TOPICS = {'foo', 'bar'}


def client_names(num_clients: int) -> Sequence[str]:
    return [f'client{i}' for i in range(num_clients)]


def empty_cluster(num_clients: int) -> Mapping[
        str, CopartitionedAssignment]:
    return {
        client: CopartitionedAssignment(topics=set(TOPICS))
        for client in client_names(num_clients)
    }


def assign(num_clients: int, num_partitions: int, replicas: int,
           cluster=None, capacity: int = None):
    cluster = empty_cluster(num_clients) if cluster is None else cluster
    assignor = CopartitionedAssignor(
        topics=TOPICS,
        cluster_asgn=cluster,
        num_partitions=num_partitions,
        replicas=replicas,
        capacity=capacity,
    )
    return assignor, assignor.get_assignment()


def actives_of(assignment) -> Mapping[str, Set[int]]:
    return {client: set(asgn.actives) for client, asgn in assignment.items()}


def standbys_of(assignment) -> Mapping[str, Set[int]]:
    return {client: set(asgn.standbys) for client, asgn in assignment.items()}


def assert_valid(assignment, num_partitions: int, num_clients: int,
                 replicas: int) -> None:
    actives = actives_of(assignment)
    standbys = standbys_of(assignment)
    expected_replicas = min(replicas, num_clients - 1)
    capacity = int(ceil(num_partitions / num_clients))

    all_actives = [p for parts in actives.values() for p in parts]
    # every partition is active on exactly one client
    assert sorted(all_actives) == list(range(num_partitions))

    for client in assignment:
        # assignments are balanced
        assert len(actives[client]) <= capacity
        # a client is never standby for a partition it is active for
        assert actives[client].isdisjoint(standbys[client])
        assert len(standbys[client]) <= capacity * expected_replicas

    # requested standby count is honored (after degrading to num_clients - 1)
    for partition in range(num_partitions):
        num_standbys = sum(
            partition in parts for parts in standbys.values())
        assert num_standbys == expected_replicas


@pytest.mark.parametrize('num_clients,num_partitions,replicas', [
    (1, 1, 0),
    (1, 8, 0),
    (1, 8, 3),
    (2, 1, 1),
    (2, 8, 1),
    (3, 8, 2),
    (3, 3, 5),
    (4, 4, 1),
    (4, 12, 3),
    (5, 3, 1),
    (6, 2, 2),
    (8, 8, 7),
])
class test_CopartitionedAssignor_invariants:

    def test_assignment_from_scratch(self, num_clients, num_partitions,
                                     replicas):
        _, assignment = assign(num_clients, num_partitions, replicas)
        assert_valid(assignment, num_partitions, num_clients, replicas)

    def test_assignment_is_sticky(self, num_clients, num_partitions,
                                  replicas):
        _, assignment = assign(num_clients, num_partitions, replicas)
        actives_before = actives_of(assignment)
        standbys_before = standbys_of(assignment)

        cluster = {
            client: CopartitionedAssignment(
                actives=set(actives_before[client]),
                standbys=set(standbys_before[client]),
                topics=set(TOPICS),
            )
            for client in assignment
        }
        _, reassigned = assign(num_clients, num_partitions, replicas,
                               cluster=cluster)
        assert_valid(reassigned, num_partitions, num_clients, replicas)
        assert actives_of(reassigned) == actives_before
        assert standbys_of(reassigned) == standbys_before

    def test_copartitioned_topics_have_same_assignment(
            self, num_clients, num_partitions, replicas):
        _, assignment = assign(num_clients, num_partitions, replicas)
        for asgn in assignment.values():
            assert asgn.topics == TOPICS

    def test_reassigns_partitions_of_dead_client(
            self, num_clients, num_partitions, replicas):
        _, assignment = assign(num_clients, num_partitions, replicas)
        survivors = list(assignment)[1:]
        if not survivors:
            pytest.skip('need at least two clients')
        cluster = {
            client: CopartitionedAssignment(
                actives=set(assignment[client].actives),
                standbys=set(assignment[client].standbys),
                topics=set(TOPICS),
            )
            for client in survivors
        }
        num_survivors = len(survivors)
        assignor = CopartitionedAssignor(
            topics=TOPICS,
            cluster_asgn=cluster,
            num_partitions=num_partitions,
            replicas=replicas,
        )
        assert_valid(assignor.get_assignment(), num_partitions,
                     num_survivors, replicas)


class test_CopartitionedAssignor:

    def test_no_clients(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(
                topics=TOPICS, cluster_asgn={}, num_partitions=4, replicas=0)

    def test_default_capacity(self):
        assignor, _ = assign(3, 8, 0)
        assert assignor.capacity == 3

    def test_explicit_capacity(self):
        assignor, assignment = assign(2, 4, 0, capacity=4)
        assert assignor.capacity == 4
        assert sorted(
            p for asgn in assignment.values() for p in asgn.actives
        ) == [0, 1, 2, 3]

    def test_not_enough_capacity(self):
        with pytest.raises(AssertionError):
            assign(2, 8, 0, capacity=1)

    @pytest.mark.parametrize('num_clients,replicas,expected', [
        (1, 0, 0),
        (1, 3, 0),
        (3, 5, 2),
        (4, 1, 1),
    ])
    def test_replicas_degrade_to_available_clients(
            self, num_clients, replicas, expected):
        assignor, _ = assign(num_clients, 4, replicas)
        assert assignor.replicas == expected

    def test_total_assigns_per_partition(self):
        assignor, _ = assign(4, 4, 2)
        assert assignor._total_assigns_per_partition(active=True) == 1
        assert assignor._total_assigns_per_partition(active=False) == 2

    def test_get_client_limit(self):
        assignor, _ = assign(2, 8, 1)
        assert assignor.capacity == 4
        assert assignor._get_client_limit(active=True) == 4
        assert assignor._get_client_limit(active=False) == 4

    def test_all_assigned(self):
        assignor, assignment = assign(2, 4, 1)
        assert assignor._all_assigned(active=True)
        assert assignor._all_assigned(active=False)
        assignment['client0'].actives.clear()
        assert not assignor._all_assigned(active=True)

    def test_assigned_partition_counts(self):
        assignor, _ = assign(2, 4, 1)
        counts = assignor._assigned_partition_counts(active=True)
        assert all(counts[partition] == 1 for partition in range(4))
        standby_counts = assignor._assigned_partition_counts(active=False)
        assert all(standby_counts[partition] == 1 for partition in range(4))

    def test_unassign_overassigned__zombie_clients(self):
        # both clients think they own all partitions
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0, 1, 2, 3}, topics=set(TOPICS)),
            'client1': CopartitionedAssignment(
                actives={0, 1, 2, 3}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=4, replicas=0)
        assignment = assignor.get_assignment()
        assert_valid(assignment, 4, 2, 0)

    def test_get_unassigned(self):
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0}, standbys={1}, topics=set(TOPICS)),
            'client1': CopartitionedAssignment(
                actives={1}, standbys={0}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=4, replicas=1)
        assert assignor._get_unassigned(active=True) == [2, 3]
        assert assignor._get_unassigned(active=False) == [2, 3]

    def test_get_unassigned__overassigned(self):
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0, 1}, topics=set(TOPICS)),
            'client1': CopartitionedAssignment(
                actives={0}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=2, replicas=0)
        with pytest.raises(AssertionError):
            assignor._get_unassigned(active=True)

    def test_client_exhausted(self):
        assignor, _ = assign(2, 4, 0)
        full = CopartitionedAssignment(actives={0, 1}, topics=set(TOPICS))
        assert assignor._client_exhausted(full, active=True)
        assert not assignor._client_exhausted(
            full, active=True, client_limit=3)
        assert not assignor._client_exhausted(
            CopartitionedAssignment(actives={0}), active=True)

    def test_can_assign(self):
        assignor, _ = assign(2, 4, 0)
        assignment = CopartitionedAssignment(actives={0}, topics=set(TOPICS))
        assert assignor._can_assign(assignment, 1, active=True)
        assert not assignor._can_assign(assignment, 0, active=True)
        assignment.assign_partition(1, active=True)
        # client is now at capacity (2)
        assert not assignor._can_assign(assignment, 2, active=True)

    def test_standby_promoted_to_active(self):
        # client1 dies, its actives are owned as standbys by client0
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0, 1}, standbys={2, 3}, topics=set(TOPICS)),
            'client2': CopartitionedAssignment(
                actives={}, standbys={}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=4, replicas=0)
        assignment = assignor.get_assignment()
        assert_valid(assignment, 4, 2, 0)
        # client0 keeps its actives, no standbys requested
        assert assignment['client0'].actives == {0, 1}
        assert assignment['client0'].standbys == set()
        assert assignment['client2'].actives == {2, 3}

    def test_promotes_standby_when_capacity_allows(self):
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0}, standbys={1}, topics=set(TOPICS)),
            'client1': CopartitionedAssignment(
                actives={}, standbys={}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=2, replicas=0, capacity=2)
        assignment = assignor.get_assignment()
        # partition 1 was a standby of client0 which had spare capacity,
        # so it is promoted rather than given to the idle client
        assert assignment['client0'].actives == {0, 1}
        assert assignment['client0'].standbys == set()
        assert assignment['client1'].actives == set()

    def test_standby_not_promoted_when_client_at_capacity(self):
        cluster = {
            'client0': CopartitionedAssignment(
                actives={0}, standbys={1}, topics=set(TOPICS)),
            'client1': CopartitionedAssignment(
                actives={}, standbys={}, topics=set(TOPICS)),
        }
        assignor = CopartitionedAssignor(
            topics=TOPICS, cluster_asgn=cluster,
            num_partitions=2, replicas=0)
        assignment = assignor.get_assignment()
        # capacity is 1, so the standby cannot be promoted
        assert assignment['client0'].actives == {0}
        assert assignment['client1'].actives == {1}

    def test_more_clients_than_partitions(self):
        _, assignment = assign(5, 2, 0)
        actives = actives_of(assignment)
        assert sorted(p for parts in actives.values() for p in parts) == [0, 1]
        assert sum(bool(parts) for parts in actives.values()) == 2

    def test_more_partitions_than_clients(self):
        _, assignment = assign(2, 9, 0)
        for asgn in assignment.values():
            assert len(asgn.actives) <= 5
        assert sorted(
            p for asgn in assignment.values() for p in asgn.actives
        ) == list(range(9))

    def test_no_partitions(self):
        _, assignment = assign(2, 0, 1)
        for asgn in assignment.values():
            assert not asgn.actives
            assert not asgn.standbys
