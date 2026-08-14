import pytest
from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor

TOPICS = {'foo', 'bar'}


def new_assignor(cluster_asgn, num_partitions, replicas=0, capacity=None):
    return CopartitionedAssignor(
        topics=TOPICS,
        cluster_asgn=cluster_asgn,
        num_partitions=num_partitions,
        replicas=replicas,
        capacity=capacity,
    )


def fresh_clients(n):
    return {
        str(i): CopartitionedAssignment(topics=TOPICS)
        for i in range(n)
    }


class test_CopartitionedAssignor:

    def test_no_clients(self):
        with pytest.raises(AssertionError):
            new_assignor({}, 4)

    def test_default_capacity_is_ceil(self):
        assert new_assignor(fresh_clients(3), 7).capacity == 3
        assert new_assignor(fresh_clients(4), 8).capacity == 2

    def test_replicas_clamped_to_num_clients(self):
        assert new_assignor(fresh_clients(2), 4, replicas=5).replicas == 1
        assert new_assignor(fresh_clients(1), 4, replicas=5).replicas == 0

    def test_not_enough_capacity(self):
        with pytest.raises(AssertionError):
            new_assignor(fresh_clients(2), 8, capacity=3)

    def test_assign_fresh_clients(self):
        assignments = new_assignor(fresh_clients(2), 4).get_assignment()
        assert assignments['0'].actives | assignments['1'].actives == {
            0, 1, 2, 3}
        assert assignments['0'].actives.isdisjoint(assignments['1'].actives)
        assert not assignments['0'].standbys
        assert not assignments['1'].standbys

    def test_assign_with_replicas(self):
        assignments = new_assignor(
            fresh_clients(3), 3, replicas=1).get_assignment()
        for assignment in assignments.values():
            assert len(assignment.actives) == 1
            assert len(assignment.standbys) == 1
            assert assignment.actives.isdisjoint(assignment.standbys)
        standbys = [p
                    for assignment in assignments.values()
                    for p in assignment.standbys]
        assert sorted(standbys) == [0, 1, 2]

    def test_unassign_extras_over_capacity(self):
        cluster_asgn = {
            '0': CopartitionedAssignment(actives={0, 1, 2, 3}, topics=TOPICS),
            '1': CopartitionedAssignment(topics=TOPICS),
        }
        assignments = new_assignor(cluster_asgn, 4).get_assignment()
        assert len(assignments['0'].actives) == 2
        assert len(assignments['1'].actives) == 2

    def test_zombie_actives_are_unassigned(self):
        # two clients claiming the same active partitions (zombie client)
        cluster_asgn = {
            '0': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
            '1': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
        }
        assignments = new_assignor(cluster_asgn, 4).get_assignment()
        assert assignments['0'].actives.isdisjoint(assignments['1'].actives)
        assert assignments['0'].actives | assignments['1'].actives == {
            0, 1, 2, 3}

    def test_sticky_assignment(self):
        cluster_asgn = {
            '0': CopartitionedAssignment(actives={0, 1}, topics=TOPICS),
            '1': CopartitionedAssignment(actives={2, 3}, topics=TOPICS),
        }
        assignments = new_assignor(cluster_asgn, 4).get_assignment()
        assert assignments['0'].actives == {0, 1}
        assert assignments['1'].actives == {2, 3}

    def test_standby_promoted_to_active(self):
        # client 1 is a standby for the partitions client 0 lost.
        cluster_asgn = {
            '0': CopartitionedAssignment(actives={0}, topics=TOPICS),
            '1': CopartitionedAssignment(
                actives={1}, standbys={2, 3}, topics=TOPICS),
        }
        assignments = new_assignor(cluster_asgn, 4).get_assignment()
        assert assignments['1'].actives == {1, 2} or (
            assignments['1'].actives == {1, 3})
        assert not assignments['1'].standbys.intersection(
            assignments['1'].actives)

    def test_no_partitions(self):
        assignments = new_assignor(fresh_clients(2), 0).get_assignment()
        assert all(not assignment.actives
                   for assignment in assignments.values())

    def test_all_partitions_assigned_when_capacity_exceeds_partitions(self):
        assignments = new_assignor(fresh_clients(4), 2).get_assignment()
        actives = [p
                   for assignment in assignments.values()
                   for p in assignment.actives]
        assert sorted(actives) == [0, 1]

    def test_standbys_never_colocated_with_active(self):
        assignments = new_assignor(
            fresh_clients(4), 8, replicas=2).get_assignment()
        for assignment in assignments.values():
            assert assignment.actives.isdisjoint(assignment.standbys)
        standby_counts = [
            sum(p in assignment.standbys
                for assignment in assignments.values())
            for p in range(8)
        ]
        assert standby_counts == [2] * 8
