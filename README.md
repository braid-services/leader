# leader

Leader election for [braid.services/proc](https://github.com/braid-services/proc),
package `leader`: a fixed set of nodes elects a leader, a singleton runs on
it, and the singleton's state is carried to the next leader by
checkpoints. Raft's election without the log.

It is being written anew from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s leader
package, around a pure state machine that a formal model drives. Nothing
here is usable yet; [PLAN.md](PLAN.md) says what comes and in what order.
