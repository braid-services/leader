// Package leader elects a leader among a fixed set of braid.services/proc
// nodes, runs a singleton on it, and carries the singleton's state to the
// next leader by checkpoints: Raft's election without the log.
//
// It is being written anew from floatdrop/grpcproc's leader package, and
// nothing is usable yet.
package leader
