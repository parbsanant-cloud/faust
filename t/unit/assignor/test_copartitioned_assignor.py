import copy
from collections import Counter
from typing import MutableMapping, Set

import pytest

from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor

TOPICS = {'foo', 'bar', 'baz'}


def new_clients(num_clients: int,
                actives: MutableMapping[str, Set[int]] = None,
                standbys: MutableMapping[str, Set[int]] = None,
                ) -> MutableMapping[str, CopartitionedAssignment]:
    actives = actives or {}
    standbys = standbys or {}
    return {
        str(client): CopartitionedAssignment(
            actives=set(actives.get(str(client), set())),
            standbys=set(standbys.get(str(client), set())),
            topics=set(TOPICS),
        )
        for client in range(num_clients)
    }


def active_counts(
        assignment: MutableMapping[str, CopartitionedAssignment],
) -> Counter:
    return Counter(
        partition
        for copartitioned in assignment.values()
        for partition in copartitioned.actives
    )


def standby_counts(
        assignment: MutableMapping[str, CopartitionedAssignment],
) -> Counter:
    return Counter(
        partition
        for copartitioned in assignment.values()
        for partition in copartitioned.standbys
    )


class test_CopartitionedAssignor:

    def test_constructor__default_capacity(self):
        assignor = CopartitionedAssignor(
            TOPICS, new_clients(3), num_partitions=8, replicas=0)
        # ceil(8 / 3)
        assert assignor.capacity == 3
        assert assignor.num_partitions == 8
        assert assignor.topics == TOPICS

    def test_constructor__exact_capacity(self):
        assignor = CopartitionedAssignor(
            TOPICS, new_clients(4), num_partitions=8, replicas=0)
        assert assignor.capacity == 2

    def test_constructor__explicit_capacity(self):
        assignor = CopartitionedAssignor(
            TOPICS, new_clients(2), num_partitions=4, replicas=0, capacity=4)
        assert assignor.capacity == 4

    def test_constructor__replicas_capped_by_clients(self):
        assignor = CopartitionedAssignor(
            TOPICS, new_clients(3), num_partitions=6, replicas=10)
        assert assignor.replicas == 2

    def test_constructor__replicas_single_client(self):
        assignor = CopartitionedAssignor(
            TOPICS, new_clients(1), num_partitions=6, replicas=3)
        assert assignor.replicas == 0

    def test_constructor__no_clients(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(TOPICS, {}, num_partitions=4, replicas=0)

    def test_constructor__not_enough_capacity(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(
                TOPICS, new_clients(2), num_partitions=8, replicas=0,
                capacity=1)

    def test_fresh_assignment(self):
        clients = new_clients(2)
        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=8, replicas=0).get_assignment()

        assert assignment is clients
        assert active_counts(assignment) == Counter(dict.fromkeys(range(8), 1))
        assert not standby_counts(assignment)
        assert all(len(a.actives) == 4 for a in assignment.values())

    def test_fresh_assignment__no_partitions(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(3), num_partitions=0,
            replicas=0).get_assignment()
        assert not active_counts(assignment)
        assert not standby_counts(assignment)

    def test_fresh_assignment__single_client(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(1), num_partitions=3,
            replicas=2).get_assignment()
        assert assignment['0'].actives == {0, 1, 2}
        # replicas capped to num_clients - 1 == 0
        assert not assignment['0'].standbys

    def test_fresh_assignment__more_clients_than_partitions(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(5), num_partitions=2,
            replicas=0).get_assignment()
        assert active_counts(assignment) == Counter({0: 1, 1: 1})
        assert all(len(a.actives) <= 1 for a in assignment.values())
        assert sum(1 for a in assignment.values() if not a.actives) == 3

    def test_fresh_assignment__fewer_clients_than_partitions(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(2), num_partitions=7,
            replicas=0).get_assignment()
        assert active_counts(assignment) == Counter(dict.fromkeys(range(7), 1))
        # capacity is ceil(7 / 2) == 4
        assert all(len(a.actives) <= 4 for a in assignment.values())

    def test_standby_assignment(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(3), num_partitions=6,
            replicas=1).get_assignment()

        assert active_counts(assignment) == Counter(dict.fromkeys(range(6), 1))
        assert standby_counts(assignment) == Counter(
            dict.fromkeys(range(6), 1))
        for copartitioned in assignment.values():
            assert copartitioned.actives.isdisjoint(copartitioned.standbys)

    def test_standby_assignment__multiple_replicas(self):
        assignment = CopartitionedAssignor(
            TOPICS, new_clients(4), num_partitions=4,
            replicas=2).get_assignment()

        assert active_counts(assignment) == Counter(dict.fromkeys(range(4), 1))
        assert standby_counts(assignment) == Counter(
            dict.fromkeys(range(4), 2))
        for copartitioned in assignment.values():
            assert copartitioned.actives.isdisjoint(copartitioned.standbys)

    def test_assignment_is_sticky(self):
        clients = new_clients(2, actives={'0': {0, 1}, '1': {2, 3}})
        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=0).get_assignment()

        assert assignment['0'].actives == {0, 1}
        assert assignment['1'].actives == {2, 3}

    def test_assignment_sticky_on_new_client(self):
        clients = new_clients(2, actives={'0': {0, 1, 2}, '1': {3, 4, 5}})
        old = copy.deepcopy(clients)
        clients['2'] = CopartitionedAssignment(topics=set(TOPICS))

        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=6, replicas=0).get_assignment()

        assert active_counts(assignment) == Counter(dict.fromkeys(range(6), 1))
        # capacity is now ceil(6 / 3) == 2, so existing clients give up their
        # extras and never gain partitions they did not already own.
        for client in old:
            assert assignment[client].actives.issubset(old[client].actives)
            assert len(assignment[client].actives) == 2
        assert len(assignment['2'].actives) == 2

    def test_assignment_does_not_rebalance_within_capacity(self):
        # capacity is ceil(4 / 3) == 2 and both original clients are already
        # at capacity, so the new client gets nothing: we optimize for not
        # over-utilizing resources.
        clients = new_clients(2, actives={'0': {0, 1}, '1': {2, 3}})
        clients['2'] = CopartitionedAssignment(topics=set(TOPICS))

        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=0).get_assignment()

        assert assignment['0'].actives == {0, 1}
        assert assignment['1'].actives == {2, 3}
        assert not assignment['2'].actives

    def test_assignment_sticky_on_removed_client(self):
        clients = new_clients(3, actives={'0': {0, 1}, '1': {2, 3}, '2': {4}})
        old = copy.deepcopy(clients)
        del clients['2']

        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=5, replicas=0).get_assignment()

        assert active_counts(assignment) == Counter(dict.fromkeys(range(5), 1))
        for client, copartitioned in assignment.items():
            new_partitions = copartitioned.actives - old[client].actives
            # only partitions of the removed client can move
            assert new_partitions.issubset(old['2'].actives)

    def test_standby_promoted_to_active(self):
        # client 2 is standby for partition 3 and has spare active capacity,
        # so it is promoted to active for it when client 1 goes away.
        clients = new_clients(
            3,
            actives={'0': {0, 1}, '1': {2, 3}},
            standbys={'0': {2}, '1': {0}, '2': {1, 3}},
        )
        del clients['1']

        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=1).get_assignment()

        assert 3 in assignment['2'].actives
        assert 3 not in assignment['2'].standbys
        assert active_counts(assignment) == Counter(dict.fromkeys(range(4), 1))
        assert standby_counts(assignment) == Counter(
            dict.fromkeys(range(4), 1))

    def test_actives_reassigned_from_removed_clients(self):
        # the remaining client takes over the actives of the removed clients.
        clients = new_clients(
            3,
            actives={'0': {0}, '1': {1}},
            standbys={'2': {0, 1}},
        )
        del clients['0']
        del clients['1']

        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0).get_assignment()

        assert assignment['2'].actives == {0, 1}
        assert not assignment['2'].standbys

    def test_unassign_extras(self):
        # one zombie client holds everything: extras must be unassigned
        # so the assignment respects capacity.
        clients = new_clients(2, actives={'0': {0, 1, 2, 3}})
        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=0).get_assignment()

        assert active_counts(assignment) == Counter(dict.fromkeys(range(4), 1))
        assert len(assignment['0'].actives) == 2
        assert len(assignment['1'].actives) == 2

    def test_unassign_overassigned(self):
        # two clients claim the same active partitions (zombie assignment)
        clients = new_clients(2, actives={'0': {0, 1}, '1': {0, 1}})
        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0).get_assignment()

        assert active_counts(assignment) == Counter({0: 1, 1: 1})

    def test_standby_extras_unassigned(self):
        clients = new_clients(
            3,
            actives={'0': {0}, '1': {1}, '2': {2}},
            standbys={'0': {1, 2}, '1': {0, 2}, '2': {0, 1}},
        )
        assignment = CopartitionedAssignor(
            TOPICS, clients, num_partitions=3, replicas=1).get_assignment()

        # capacity=1, replicas=1 so each client can hold one standby only
        assert all(len(a.standbys) <= 1 for a in assignment.values())
        assert standby_counts(assignment) == Counter(
            dict.fromkeys(range(3), 1))

    def test__all_assigned(self):
        clients = new_clients(2, actives={'0': {0}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0)

        assert not assignor._all_assigned(active=True)
        clients['1'].assign_partition(1, active=True)
        assert assignor._all_assigned(active=True)

    def test__all_assigned__standbys(self):
        clients = new_clients(2, actives={'0': {0}, '1': {1}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=1)

        assert not assignor._all_assigned(active=False)
        clients['0'].assign_partition(1, active=False)
        clients['1'].assign_partition(0, active=False)
        assert assignor._all_assigned(active=False)

    def test__get_unassigned(self):
        clients = new_clients(2, actives={'0': {0}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=3, replicas=0)
        assert assignor._get_unassigned(active=True) == [1, 2]

    def test__get_unassigned__standbys_repeated_per_replica(self):
        clients = new_clients(3, actives={'0': {0}, '1': {1}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=2)
        assert assignor._get_unassigned(active=False) == [0, 0, 1, 1]

    def test__get_client_limit(self):
        clients = new_clients(4)
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=8, replicas=2)
        assert assignor.capacity == 2
        assert assignor._get_client_limit(active=True) == 2
        assert assignor._get_client_limit(active=False) == 4

    def test__client_exhausted(self):
        clients = new_clients(2, actives={'0': {0, 1}, '1': {2}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=0)
        assert assignor._client_exhausted(clients['0'], active=True)
        assert not assignor._client_exhausted(clients['1'], active=True)
        assert assignor._client_exhausted(
            clients['1'], active=True, client_limit=1)

    def test__can_assign(self):
        clients = new_clients(2, actives={'0': {0, 1}, '1': {2}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=4, replicas=1)

        # client 0 is at capacity for actives
        assert not assignor._can_assign(clients['0'], 3, active=True)
        assert assignor._can_assign(clients['1'], 3, active=True)
        # cannot be standby for a partition it is active for
        assert not assignor._can_assign(clients['1'], 2, active=False)
        assert assignor._can_assign(clients['1'], 0, active=False)

    def test__find_promotable_standby(self):
        clients = new_clients(2, standbys={'1': {0}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0)
        candidates = iter([clients['0'], clients['1']])
        assert assignor._find_promotable_standby(0, candidates) is clients['1']

    def test__find_promotable_standby__none(self):
        clients = new_clients(2)
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0)
        candidates = iter([clients['0'], clients['1']])
        assert assignor._find_promotable_standby(0, candidates) is None

    def test__find_round_robin_assignable__none_when_exhausted(self):
        clients = new_clients(2, actives={'0': {0}, '1': {1}})
        assignor = CopartitionedAssignor(
            TOPICS, clients, num_partitions=2, replicas=0)
        candidates = iter([clients['0'], clients['1']])
        assert assignor._find_round_robin_assignable(
            0, candidates, active=True) is None

    def test_every_partition_assigned_exactly_once(self):
        for num_clients in range(1, 7):
            for num_partitions in range(0, 9):
                replicas = min(2, max(num_clients - 1, 0))
                assignment = CopartitionedAssignor(
                    TOPICS, new_clients(num_clients),
                    num_partitions=num_partitions,
                    replicas=replicas).get_assignment()
                assert active_counts(assignment) == Counter(
                    dict.fromkeys(range(num_partitions), 1))
                expected_standbys = Counter({
                    partition: replicas
                    for partition in range(num_partitions)
                } if replicas else {})
                assert standby_counts(assignment) == expected_standbys
