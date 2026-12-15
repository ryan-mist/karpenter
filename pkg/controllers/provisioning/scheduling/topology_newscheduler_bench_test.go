//go:build test_performance

/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package scheduling_test

import (
	"fmt"
	"testing"

	"sigs.k8s.io/karpenter/pkg/controllers/provisioning/scheduling"
	topologystate "sigs.k8s.io/karpenter/pkg/state/topology"
)

// benchSchedulerSink keeps the benchmarked schedulers alive so the compiler can't drop their construction.
var benchSchedulerSink *scheduling.Scheduler

// BenchmarkTopologyAndNewScheduler times the topology part of Provisioner.NewScheduler end to end: open the topology
// simulation over the pods and state nodes, then build the scheduler that wraps every state node. Registering the
// state nodes' hostnames moved from NewScheduler into the simulation, so only this pair is comparable across that move.
func BenchmarkTopologyAndNewScheduler(b *testing.B) {
	for _, n := range []int{0, 100, 500, 1000} {
		s := Scenario{Nodes: n, PodsPerNode: 10, NodePools: 1, DaemonSets: 0}
		b.Run(fmt.Sprintf("vector=nodes/n=%d", n), func(b *testing.B) {
			f := *buildScenario(b, s) // a copy: the fixture is cached and shared with other benchmarks
			ts := topologystate.NewState(f.clk, f.client, f.cluster)
			pods := makeDiversePods(s.Nodes * s.PodsPerNode)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				topology, err := scheduling.NewTopology(f.ctx, ts, f.stateNodes, f.nodePools, f.itsByNP, pods)
				if err != nil {
					b.Fatalf("creating topology: %s", err)
				}
				f.topology = topology
				benchSchedulerSink = newSchedulerFromScenario(&f)
			}
		})
	}
}
