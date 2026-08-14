import pytest
from faust.assignor.client_assignment import CopartitionedAssignment
from faust.assignor.copartitioned_assignor import CopartitionedAssignor

TOPICS = {'foo', 'bar'}


def assignor(cluster_asgn, num_partitions, replicas=0, capacity=None):
    return CopartitionedAssignor(
        topics=TOPICS,
        cluster_asgn=cluster_asgn,
        num_partitions=num_partitions,
        replicas=replicas,
        capacity=capacity,
    )


def clients(names, actives=None, standbys=None):
    actives = actives or {}
    standbys = standbys or {}
    return {
        name: CopartitionedAssignment(
            actives=set(actives.get(name, set())),
            standbys=set(standbys.get(name, set())),
            topics=set(TOPICS),
        )
        for name in names
    }


class test_CopartitionedAssignor:

    def test_no_clients(self):
        with pytest.raises(AssertionError):
            assignor({}, 4)

    def test_default_capacity_is_balanced(self):
        assert assignor(clients(['c1', 'c2', 'c3']), 7).capacity == 3
        assert assignor(clients(['c1', 'c2']), 4).capacity == 2
        assert assignor(clients(['c1']), 0).capacity == 0

    def test_replicas_limited_by_number_of_clients(self):
        assert assignor(clients(['c1', 'c2']), 4, replicas=4).replicas == 1
        assert assignor(clients(['c1']), 4, replicas=4).replicas == 0

    def test_capacity_must_fit_all_partitions(self):
        with pytest.raises(AssertionError):
            assignor(clients(['c1', 'c2']), 8, capacity=3)

    def test_fresh_assignment_is_balanced(self):
        assignment = assignor(clients(['c1', 'c2']), 4).get_assignment()

        assert assignment['c1'].actives | assignment['c2'].actives == {
            0, 1, 2, 3}
        assert len(assignment['c1'].actives) == 2
        assert len(assignment['c2'].actives) == 2
        assert not assignment['c1'].standbys
        assert not assignment['c2'].standbys

    def test_fresh_assignment_with_standbys(self):
        assignment = assignor(
            clients(['c1', 'c2', 'c3']), 3, replicas=1).get_assignment()

        for client, asgn in assignment.items():
            assert asgn.actives.isdisjoint(asgn.standbys), client
        assert {
            partition
            for asgn in assignment.values()
            for partition in asgn.standbys
        } == {0, 1, 2}

    def test_assignment_is_sticky(self):
        cluster_asgn = clients(
            ['c1', 'c2'],
            actives={'c1': {0, 1}, 'c2': {2, 3}},
        )

        assignment = assignor(cluster_asgn, 4).get_assignment()

        assert assignment['c1'].actives == {0, 1}
        assert assignment['c2'].actives == {2, 3}

    def test_extras_unassigned_when_client_added(self):
        cluster_asgn = clients(
            ['c1', 'c2', 'c3'],
            actives={'c1': {0, 1, 2}, 'c2': {3, 4, 5}},
        )

        assignment = assignor(cluster_asgn, 6).get_assignment()

        assert len(assignment['c1'].actives) == 2
        assert len(assignment['c2'].actives) == 2
        assert len(assignment['c3'].actives) == 2

    def test_standby_promoted_to_active_when_client_removed(self):
        cluster_asgn = clients(
            ['c1', 'c2'],
            actives={'c1': {0}, 'c2': {1}},
            standbys={'c1': {1}, 'c2': {0}},
        )
        del cluster_asgn['c2']

        assignment = assignor(cluster_asgn, 2, replicas=1).get_assignment()

        assert assignment['c1'].actives == {0, 1}
        # cannot be standby for its own actives, and no other client is left.
        assert not assignment['c1'].standbys

    def test_duplicate_actives_are_revoked(self):
        # two clients claiming the same active partition (zombie client).
        cluster_asgn = clients(
            ['c1', 'c2'],
            actives={'c1': {0, 1}, 'c2': {0, 1}},
        )

        assignment = assignor(cluster_asgn, 2).get_assignment()

        assert assignment['c1'].actives.isdisjoint(assignment['c2'].actives)
        assert assignment['c1'].actives | assignment['c2'].actives == {0, 1}

    def test_duplicate_standbys_are_revoked(self):
        cluster_asgn = clients(
            ['c1', 'c2', 'c3'],
            actives={'c1': {0}, 'c2': {1}, 'c3': {2}},
            standbys={'c1': {1}, 'c2': {0}, 'c3': {0}},
        )

        assignment = assignor(cluster_asgn, 3, replicas=1).get_assignment()

        standby_counts = {}
        for asgn in assignment.values():
            for partition in asgn.standbys:
                standby_counts[partition] = standby_counts.get(
                    partition, 0) + 1
        assert standby_counts == {0: 1, 1: 1, 2: 1}

    def test_standbys_never_colocated_with_actives(self):
        assignment = assignor(
            clients(['c1', 'c2', 'c3']), 6, replicas=2).get_assignment()

        for asgn in assignment.values():
            assert asgn.actives.isdisjoint(asgn.standbys)

    def test_standbys_capped_by_replicas(self):
        cluster_asgn = clients(
            ['c1', 'c2'],
            actives={'c1': {0}, 'c2': {1}},
            standbys={'c1': {1}, 'c2': {0}},
        )

        assignment = assignor(cluster_asgn, 2, replicas=0).get_assignment()

        assert not assignment['c1'].standbys
        assert not assignment['c2'].standbys

    def test_no_partitions(self):
        assignment = assignor(clients(['c1', 'c2']), 0).get_assignment()

        assert not assignment['c1'].actives
        assert not assignment['c2'].actives

    def test_more_clients_than_partitions(self):
        assignment = assignor(clients(['c1', 'c2', 'c3']), 2).get_assignment()

        assigned = [
            partition
            for asgn in assignment.values()
            for partition in asgn.actives
        ]
        assert sorted(assigned) == [0, 1]

    def test_topics_stored_as_set(self):
        assert assignor(clients(['c1']), 1).topics == TOPICS
