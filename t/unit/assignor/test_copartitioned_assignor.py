import copy
from collections import Counter

import pytest
from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor
from hypothesis import HealthCheck, given, settings
from hypothesis.strategies import integers

TOPICS = {'foo', 'bar'}


def new_clients(num_clients, actives=None, standbys=None):
    return {
        str(client): CopartitionedAssignment(
            actives=set(actives[client]) if actives else None,
            standbys=set(standbys[client]) if standbys else None,
            topics=set(TOPICS),
        )
        for client in range(num_clients)
    }


def assign(clients, num_partitions, replicas, capacity=None):
    return CopartitionedAssignor(
        topics=TOPICS,
        cluster_asgn=clients,
        num_partitions=num_partitions,
        replicas=replicas,
        capacity=capacity,
    ).get_assignment()


def actives_counter(assignment):
    return Counter(partition
                   for assgn in assignment.values()
                   for partition in assgn.actives)


def standbys_counter(assignment):
    return Counter(partition
                   for assgn in assignment.values()
                   for partition in assgn.standbys)


def assert_valid(assignment, num_partitions, replicas):
    all_partitions = set(range(num_partitions))
    expected_standbys = min(replicas, len(assignment) - 1)

    actives = actives_counter(assignment)
    assert set(actives) == all_partitions
    assert all(count == 1 for count in actives.values())

    standbys = standbys_counter(assignment)
    assert all(count == expected_standbys for count in standbys.values())
    if expected_standbys:
        assert set(standbys) == all_partitions
    else:
        assert not standbys

    for assgn in assignment.values():
        assert assgn.actives.isdisjoint(assgn.standbys)


class test_CopartitionedAssignor:

    def test_no_clients_raises(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(
                topics=TOPICS, cluster_asgn={}, num_partitions=4, replicas=0)

    def test_not_enough_capacity_raises(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(
                topics=TOPICS,
                cluster_asgn=new_clients(2),
                num_partitions=8,
                replicas=0,
                capacity=1,
            )

    def test_default_capacity_is_ceil_partitions_per_client(self):
        assignor = CopartitionedAssignor(
            topics=TOPICS,
            cluster_asgn=new_clients(3),
            num_partitions=7,
            replicas=0,
        )
        assert assignor.capacity == 3
        assert assignor.topics == TOPICS

    def test_replicas_capped_at_num_clients_minus_one(self):
        assignor = CopartitionedAssignor(
            topics=TOPICS,
            cluster_asgn=new_clients(3),
            num_partitions=8,
            replicas=10,
        )
        assert assignor.replicas == 2

    def test_replicas_greater_than_clients_is_handled(self):
        assignment = assign(new_clients(3), num_partitions=6, replicas=99)
        assert_valid(assignment, 6, 99)
        assert all(len(assgn.standbys) == 4
                   for assgn in assignment.values())

    def test_single_client_gets_everything(self):
        assignment = assign(new_clients(1), num_partitions=4, replicas=2)
        assert assignment['0'].actives == {0, 1, 2, 3}
        assert assignment['0'].standbys == set()

    def test_fresh_assignment_is_balanced(self):
        assignment = assign(new_clients(3), num_partitions=8, replicas=1)
        assert_valid(assignment, 8, 1)
        active_counts = [len(assgn.actives) for assgn in assignment.values()]
        assert max(active_counts) - min(active_counts) <= 1
        standby_counts = [len(assgn.standbys) for assgn in assignment.values()]
        assert max(standby_counts) - min(standby_counts) <= 1

    def test_fresh_assignment_no_partitions(self):
        assignment = assign(new_clients(3), num_partitions=0, replicas=1)
        assert all(not assgn.actives and not assgn.standbys
                   for assgn in assignment.values())

    def test_more_clients_than_partitions(self):
        assignment = assign(new_clients(5), num_partitions=2, replicas=1)
        assert_valid(assignment, 2, 1)

    def test_existing_valid_assignment_is_preserved(self):
        clients = new_clients(
            3,
            actives=[[0, 1], [2, 3], [4, 5]],
            standbys=[[2, 4], [0, 5], [1, 3]],
        )
        before = copy.deepcopy(clients)
        assignment = assign(clients, num_partitions=6, replicas=1)
        assert_valid(assignment, 6, 1)
        for client, assgn in assignment.items():
            assert assgn.actives == before[client].actives
            assert assgn.standbys == before[client].standbys

    def test_sticky_when_client_leaves(self):
        clients = new_clients(3)
        assignment = assign(clients, num_partitions=6, replicas=1)
        before = copy.deepcopy(assignment)
        orphaned = before['2'].actives

        del assignment['2']
        assignment = assign(assignment, num_partitions=6, replicas=1)
        assert_valid(assignment, 6, 1)
        for client, assgn in assignment.items():
            assert all(partition in before[client].actives or
                       partition in orphaned
                       for partition in assgn.actives)

    def test_sticky_when_client_joins(self):
        clients = new_clients(3)
        assignment = assign(clients, num_partitions=6, replicas=1)
        before = copy.deepcopy(assignment)

        assignment['3'] = CopartitionedAssignment(topics=set(TOPICS))
        assignment = assign(assignment, num_partitions=6, replicas=1)
        assert_valid(assignment, 6, 1)
        for client, assgn in assignment.items():
            if client in before:
                # existing clients only keep partitions they already had
                assert assgn.actives.issubset(before[client].actives)

    def test_zombie_duplicate_actives_are_unassigned(self):
        clients = new_clients(
            2,
            actives=[[0, 1], [0, 1]],
            standbys=[[], []],
        )
        assignment = assign(clients, num_partitions=2, replicas=0)
        assert_valid(assignment, 2, 0)
        assert len(assignment['0'].actives) == 1
        assert len(assignment['1'].actives) == 1

    def test_standby_is_promoted_to_active(self):
        clients = new_clients(
            2,
            actives=[[], []],
            standbys=[[0], [1]],
        )
        assignment = assign(clients, num_partitions=2, replicas=0)
        assert assignment['0'].actives == {0}
        assert assignment['1'].actives == {1}
        assert not assignment['0'].standbys
        assert not assignment['1'].standbys

    def test_over_assigned_client_loses_extras(self):
        clients = new_clients(
            2,
            actives=[[0, 1, 2, 3], []],
            standbys=[[], []],
        )
        assignment = assign(clients, num_partitions=4, replicas=0)
        assert_valid(assignment, 4, 0)
        assert len(assignment['0'].actives) == 2
        assert len(assignment['1'].actives) == 2

    @pytest.mark.parametrize('num_clients,num_partitions,replicas', [
        (1, 1, 0),
        (1, 8, 3),
        (2, 1, 1),
        (2, 4, 1),
        (3, 7, 2),
        (4, 4, 3),
        (4, 16, 1),
        (5, 3, 4),
        (8, 32, 2),
    ])
    def test_assignment_invariants(self, num_clients, num_partitions,
                                   replicas):
        assignment = assign(
            new_clients(num_clients), num_partitions, replicas)
        assert_valid(assignment, num_partitions, replicas)

    @given(num_partitions=integers(min_value=0, max_value=32),
           replicas=integers(min_value=0, max_value=8),
           num_clients=integers(min_value=1, max_value=16))
    @settings(deadline=None, max_examples=50,
              suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test_fresh_assignment_always_valid(self, num_partitions, replicas,
                                           num_clients):
        assignment = assign(
            new_clients(num_clients), num_partitions, replicas)
        assert_valid(assignment, num_partitions, replicas)

    @given(num_partitions=integers(min_value=1, max_value=32),
           replicas=integers(min_value=0, max_value=4),
           num_clients=integers(min_value=2, max_value=16))
    @settings(deadline=None, max_examples=50,
              suppress_health_check=[HealthCheck.function_scoped_fixture])
    def test_reassignment_after_client_leaves_always_valid(
            self, num_partitions, replicas, num_clients):
        assignment = assign(
            new_clients(num_clients), num_partitions, replicas)
        del assignment[str(num_clients - 1)]
        assignment = assign(assignment, num_partitions, replicas)
        assert_valid(assignment, num_partitions, replicas)
