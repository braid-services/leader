// Package leader elects a leader among a set of braid.services/proc nodes,
// runs a singleton on it, and carries the singleton's state to the next
// leader by checkpoints: Raft's election without the log.
//
// Every voter runs its part with [Start], or with [Child] under a
// supervisor of yours, given a [Spec]: the [Cluster] (its name and first
// voters), a [Store] for the voter's term, vote, state and voter set, and
// the singleton to run while the node leads. The singleton gets a [Lease] and
// the state the last leader checkpointed. [Lease.Checkpoint] replicates
// a new state and returns once a majority of the voters holds it; the
// next leader starts its singleton from it, or from a later one.
//
// Any node, voter or not, reaches the singleton with [Cluster.Call], which
// follows leadership as it moves, and asks a voter what it believes with
// [Cluster.Status]. [Cluster.Resign] hands over before a leader's node
// stops.
//
// The voter set is part of the state the leader replicates.
// [Cluster.AddVoter] and [Cluster.RemoveVoter] change it while the cluster
// runs, one node at a time, as Raft's single-server change does: a node to
// be added runs its elector first, and a node removed is stopped after.
//
// The election keeps four promises, whatever the network does, as long as
// each voter's Store keeps what it saved: at most one leader per term; a
// voter votes once per term; a checkpoint that returned is in the state of
// every later leader; a singleton starts only once a majority holds the
// state it starts from. It promises nothing about time: a leader cut off
// from the others leads for up to two election timeouts, while the others
// may elect another, so two singletons can run at once. [Lease.Term] is a
// fencing token for a resource that must refuse the older one.
package leader
