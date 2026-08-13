from collections import Counter

import pytest
from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor

TOPICS = {'foo', 'bar'}


def fresh_clients(num_clients):
    return {
        str(client): CopartitionedAssignment(topics=TOPICS)
        for client in range(num_clients)
    }


def active_counts(assignments):
    return Counter(
        partition
        for assignment in assignments.values()
        for partition in assignment.actives
    )


def standby_counts(assignments):
    return Counter(
        partition
        for assignment in assignments.values()
        for partition in assignment.standbys
    )


class test_CopartitionedAssignor:

    def test_no_clients(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(TOPICS, {}, 8, replicas=0)

    def test_default_capacity_is_balanced(self):
        assignor = CopartitionedAssignor(
            TOPICS, fresh_clients(3), 8, replicas=0)
        assert assignor.capacity == 3

    def test_not_enough_capacity(self):
        with pytest.raises(AssertionError):
            CopartitionedAssignor(
                TOPICS, fresh_clients(2), 8, replicas=0, capacity=3)

    def test_replicas_capped_by_number_of_clients(self):
        assignor = CopartitionedAssignor(
            TOPICS, fresh_clients(3), 8, replicas=10)
        assert assignor.replicas == 2

    def test_replicas_capped_for_single_client(self):
        assignor = CopartitionedAssignor(
            TOPICS, fresh_clients(1), 4, replicas=3)
        assert assignor.replicas == 0
        assignments = assignor.get_assignment()
        assert assignments['0'].actives == {0, 1, 2, 3}
        assert not assignments['0'].standbys

    def test_no_partitions(self):
        assignments = CopartitionedAssignor(
            TOPICS, fresh_clients(2), 0, replicas=1).get_assignment()
        assert all(not assignment.actives and not assignment.standbys
                   for assignment in assignments.values())

    def test_fresh_assignment_is_balanced(self):
        assignments = CopartitionedAssignor(
            TOPICS, fresh_clients(2), 4, replicas=1).get_assignment()
        assert active_counts(assignments) == {0: 1, 1: 1, 2: 1, 3: 1}
        assert standby_counts(assignments) == {0: 1, 1: 1, 2: 1, 3: 1}
        for assignment in assignments.values():
            assert len(assignment.actives) == 2
            assert assignment.actives.isdisjoint(assignment.standbys)

    def test_sticky_assignment_is_preserved(self):
        client_assignments = {
            '0': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
            '1': CopartitionedAssignment(actives={2, 3}, topics=TOPICS),
        }
        assignments = CopartitionedAssignor(
            TOPICS, client_assignments, 4, replicas=0).get_assignment()
        assert assignments['0'].actives == {0, 1}
        assert assignments['1'].actives == {2, 3}

    def test_zombie_duplicate_actives_are_unassigned(self):
        # Two clients claiming the same active partitions (zombie client),
        # each partition must end up assigned exactly once.
        client_assignments = {
            '0': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
            '1': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
        }
        assignments = CopartitionedAssignor(
            TOPICS, client_assignments, 2, replicas=0).get_assignment()
        assert active_counts(assignments) == {0: 1, 1: 1}

    def test_duplicate_standbys_are_unassigned(self):
        client_assignments = {
            '0': CopartitionedAssignment(actives={0}, standbys={1},
                                         topics=TOPICS),
            '1': CopartitionedAssignment(actives={1}, standbys={0},
                                         topics=TOPICS),
            '2': CopartitionedAssignment(actives=set(), standbys={0, 1},
                                         topics=TOPICS),
        }
        assignments = CopartitionedAssignor(
            TOPICS, client_assignments, 2, replicas=1).get_assignment()
        assert active_counts(assignments) == {0: 1, 1: 1}
        assert standby_counts(assignments) == {0: 1, 1: 1}

    def test_standby_promoted_to_active_when_client_removed(self):
        client_assignments = {
            '0': CopartitionedAssignment(actives={0}, standbys={1},
                                         topics=TOPICS),
            '1': CopartitionedAssignment(actives={1}, standbys={0},
                                         topics=TOPICS),
        }
        # client '1' is gone, its active partition should be promoted
        # from the standby of client '0'.
        del client_assignments['1']
        assignments = CopartitionedAssignor(
            TOPICS, client_assignments, 2, replicas=0).get_assignment()
        assert assignments['0'].actives == {0, 1}
        assert not assignments['0'].standbys

    def test_extra_standbys_dropped_when_replicas_decreased(self):
        client_assignments = {
            '0': CopartitionedAssignment(actives={0}, standbys={1, 2, 3},
                                         topics=TOPICS),
            '1': CopartitionedAssignment(actives={1}, standbys={0, 2, 3},
                                         topics=TOPICS),
            '2': CopartitionedAssignment(actives={2}, standbys={0, 1, 3},
                                         topics=TOPICS),
            '3': CopartitionedAssignment(actives={3}, standbys={0, 1, 2},
                                         topics=TOPICS),
        }
        assignments = CopartitionedAssignor(
            TOPICS, client_assignments, 4, replicas=1).get_assignment()
        assert standby_counts(assignments) == {0: 1, 1: 1, 2: 1, 3: 1}
        for assignment in assignments.values():
            assert len(assignment.standbys) == 1

    def test_capacity_limits_actives_per_client(self):
        assignments = CopartitionedAssignor(
            TOPICS, fresh_clients(4), 4, replicas=0, capacity=1,
        ).get_assignment()
        assert active_counts(assignments) == {0: 1, 1: 1, 2: 1, 3: 1}
        for assignment in assignments.values():
            assert len(assignment.actives) == 1

    def test_standbys_never_colocated_with_active(self):
        assignments = CopartitionedAssignor(
            TOPICS, fresh_clients(4), 8, replicas=2).get_assignment()
        for assignment in assignments.values():
            assert assignment.actives.isdisjoint(assignment.standbys)
        assert standby_counts(assignments) == {
            partition: 2 for partition in range(8)}
