package leader_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/actor"
	"braid.services/leader"
	"braid.services/proc"
)

// adder adds up what it is called with, and checkpoints the total before
// it answers, so that the next leader's adder goes on from it.
type adder struct {
	actor.CallsOnly[*wrapperspb.Int64Value]
	lease *leader.Lease[*wrapperspb.Int64Value]
	total int64
}

func (c *adder) HandleCall(p *proc.Process[*wrapperspb.Int64Value], m proc.Msg[*wrapperspb.Int64Value]) (proto.Message, error) {
	c.total += m.Body.GetValue()
	if err := c.lease.Checkpoint(p.Context(), wrapperspb.Int64(c.total)); err != nil {
		return nil, err
	}
	return wrapperspb.Int64(c.total), nil
}

// One voter, which elects itself, runs the adder, and is called. A
// cluster's voters each run Start with the same Cluster, and a File each.
func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	node, err := proc.NewNode(proc.Config{Name: "a", Resolver: proc.StaticResolver{}, Admit: proc.AdmitAll})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := node.Stop(context.Background()); err != nil {
			log.Print(err)
		}
	}()

	cluster := leader.Cluster{Name: "sum", Voters: []string{"a"}}
	_, err = leader.Start(node, leader.Spec[*wrapperspb.Int64Value]{
		Cluster: cluster,
		Store:   leader.Memory(),
		Singleton: func(l *leader.Lease[*wrapperspb.Int64Value], state *wrapperspb.Int64Value) (actor.ChildSpec, error) {
			return actor.Child("adder", func() *adder { return &adder{lease: l, total: state.GetValue()} }), nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	for _, n := range []int64{2, 3} {
		total, err := cluster.Call[*wrapperspb.Int64Value](ctx, node, "adder", wrapperspb.Int64(n))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(total.GetValue())
	}
	// Output:
	// 2
	// 5
}
