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

package disruption_test

import (
	"context"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	clock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakecr "sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider/fake"
	"sigs.k8s.io/karpenter/pkg/controllers/state"
)

var (
	budgetDiffSequences = flag.Int("disruptionbudget.sequences", 1000, "number of random mutation sequences the disruption budget differential test runs; set 10000 or more for a thorough local run")
	budgetDiffSteps     = flag.Int("disruptionbudget.steps", 60, "number of mutations per sequence in the disruption budget differential test")
	budgetDiffSeed      = flag.Uint64("disruptionbudget.seed", 1, "seed of the first sequence in the disruption budget differential test, pinned so unrelated changes don't surface new counterexamples; 0 picks a random seed")
)

// budgetDiffNode is the generator's model of one named NodeClaim/Node pair. Each step mutates a field or two and pushes
// a fresh object to cluster state, the way the informers do, so transitions look like a real lifecycle (NotReady flaps
// on an otherwise stable node, a reboot starts and finishes, labels move) rather than independent random objects.
type budgetDiffNode struct {
	name string

	ncPID        int // 0 main, 1 alternate, 2 not launched (empty)
	ncPool       int // 0 pool-a, 1 pool-b, 2 "" value, 3 absent
	ncLaunched   int // 0 absent, 1 True, 2 False
	ncRegistered int
	ncInit       int
	ncReboot     int // 0 absent, 1 True, 2 False/Succeeded, 3 False/Failed
	ncTerm       int // 0 absent, 1 True, 2 False
	ncDeleting   bool

	nodePID    int // 0 main, 1 alternate, 2 empty
	nodePool   int // 0 pool-a, 1 pool-b, 2 absent (unmanaged from UpdateNode's view)
	nodeReg    bool
	nodeInit   int // 0 "true", 1 absent, 2 "false"
	nodeIT     bool
	nodeReady  int // 0 True, 1 False, 2 Unknown, 3 absent
	nodeDelete bool
}

var budgetDiffNodePools = []string{"pool-a", "pool-b", ""}

func (w *budgetDiffNode) pid(choice int) string {
	switch choice {
	case 0:
		return "fake:///" + w.name
	case 1:
		return "fake:///" + w.name + "-alt"
	default:
		return ""
	}
}

func budgetDiffPick(r *rand.Rand, weights ...int) int {
	total := 0
	for _, w := range weights {
		total += w
	}
	x := r.IntN(total)
	for i, w := range weights {
		if x < w {
			return i
		}
		x -= w
	}
	return len(weights) - 1
}

func (w *budgetDiffNode) randomizeNodeClaimField(r *rand.Rand) {
	switch r.IntN(9) {
	case 0:
		w.ncPID = budgetDiffPick(r, 85, 8, 7)
	case 1:
		w.ncPool = budgetDiffPick(r, 40, 40, 10, 10)
	case 2:
		w.ncLaunched = r.IntN(3)
	case 3:
		w.ncRegistered = r.IntN(3)
	case 4:
		w.ncInit = r.IntN(3)
	case 5, 6:
		w.ncReboot = budgetDiffPick(r, 40, 25, 25, 10)
	case 7:
		w.ncTerm = budgetDiffPick(r, 60, 20, 20)
	case 8:
		w.ncDeleting = r.IntN(5) == 0
	}
}

func (w *budgetDiffNode) randomizeNodeField(r *rand.Rand) {
	switch r.IntN(8) {
	case 0:
		w.nodePID = budgetDiffPick(r, 85, 8, 7)
	case 1:
		w.nodePool = budgetDiffPick(r, 40, 40, 20)
	case 2:
		w.nodeReg = r.IntN(4) != 0
	case 3:
		w.nodeInit = budgetDiffPick(r, 70, 20, 10)
	case 4:
		w.nodeIT = r.IntN(10) != 0
	case 5, 6:
		w.nodeReady = budgetDiffPick(r, 55, 20, 15, 10)
	case 7:
		w.nodeDelete = r.IntN(6) == 0
	}
}

func newBudgetDiffNode(r *rand.Rand, name string) *budgetDiffNode {
	w := &budgetDiffNode{name: name}
	for range 12 {
		w.randomizeNodeClaimField(r)
		w.randomizeNodeField(r)
	}
	// Start most pairs healthy so the counted paths are exercised often.
	if r.IntN(2) == 0 {
		w.ncPID, w.nodePID, w.nodePool, w.ncPool, w.nodeReg, w.nodeInit, w.nodeIT, w.nodeReady = 0, 0, w.nodePool%2, w.nodePool%2, true, 0, true, 0
		w.ncTerm, w.ncDeleting, w.nodeDelete = 0, false, false
	}
	return w
}

func budgetDiffSetCondition(nc *v1.NodeClaim, t string, choice int) {
	switch choice {
	case 1:
		nc.StatusConditions().SetTrue(t)
	case 2:
		nc.StatusConditions().SetFalse(t, "Test", "test")
	}
}

func (w *budgetDiffNode) nodeClaim() *v1.NodeClaim {
	nc := &v1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: w.name, Labels: map[string]string{}},
		Status:     v1.NodeClaimStatus{ProviderID: w.pid(w.ncPID), NodeName: w.name},
	}
	if w.ncPool < 3 {
		nc.Labels[v1.NodePoolLabelKey] = budgetDiffNodePools[w.ncPool]
	}
	if w.ncDeleting {
		nc.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		nc.Finalizers = []string{v1.TerminationFinalizer}
	}
	budgetDiffSetCondition(nc, v1.ConditionTypeLaunched, w.ncLaunched)
	budgetDiffSetCondition(nc, v1.ConditionTypeRegistered, w.ncRegistered)
	budgetDiffSetCondition(nc, v1.ConditionTypeInitialized, w.ncInit)
	budgetDiffSetCondition(nc, v1.ConditionTypeInstanceTerminating, w.ncTerm)
	switch w.ncReboot {
	case 1:
		nc.StatusConditions().SetTrue(v1.ConditionTypeRebooting)
	case 2:
		nc.StatusConditions().SetFalse(v1.ConditionTypeRebooting, v1.RebootReasonSucceeded, "rebooted")
	case 3:
		nc.StatusConditions().SetFalse(v1.ConditionTypeRebooting, "Failed", "failed")
	}
	return nc
}

func (w *budgetDiffNode) node() *corev1.Node {
	n := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: w.name, Labels: map[string]string{}},
		Spec:       corev1.NodeSpec{ProviderID: w.pid(w.nodePID)},
	}
	if w.nodePool < 2 {
		n.Labels[v1.NodePoolLabelKey] = budgetDiffNodePools[w.nodePool]
	}
	if w.nodeReg {
		n.Labels[v1.NodeRegisteredLabelKey] = "true"
	}
	switch w.nodeInit {
	case 0:
		n.Labels[v1.NodeInitializedLabelKey] = "true"
	case 2:
		n.Labels[v1.NodeInitializedLabelKey] = "false"
	}
	if w.nodeIT {
		n.Labels[corev1.LabelInstanceTypeStable] = "default-instance-type"
	}
	if w.nodeDelete {
		n.DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
		n.Finalizers = []string{v1.TerminationFinalizer}
	}
	if w.nodeReady < 3 {
		n.Status.Conditions = []corev1.NodeCondition{{
			Type:   corev1.NodeReady,
			Status: []corev1.ConditionStatus{corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionUnknown}[w.nodeReady],
		}}
	}
	return n
}

// budgetDiffReasons covers both disrupting counts: Unhealthy's, and the one every other reason shares.
var budgetDiffReasons = []v1.DisruptionReason{
	v1.DisruptionReasonEmpty, v1.DisruptionReasonUnderutilized, v1.DisruptionReasonDrifted, v1.DisruptionReasonUnhealthy,
}

// nodePoolStatsFromNodes is the budget count computed from scratch, by evaluating the rule on every node. It was
// NodePoolStats over a deep copy of cluster state before cluster state kept the counts, and is now the reference those
// counts are checked against.
func nodePoolStatsFromNodes(nodes []*state.StateNode, reason v1.DisruptionReason) (numNodes, disrupting map[string]int) {
	numNodes = map[string]int{}
	disrupting = map[string]int{}
	for _, node := range nodes {
		if b, counted := node.DisruptionBudgetContribution(); counted {
			numNodes[b.NodePool]++
			if b.Disrupting(reason) {
				disrupting[b.NodePool]++
			}
		}
	}
	return numNodes, disrupting
}

// budgetDiffReference is the from-scratch answer the aggregate must match after every step.
type budgetDiffReference struct {
	stats map[v1.DisruptionReason][2]map[string]int // reason -> numNodes, disrupting
	ids   map[string]state.DisruptingNodeIDs        // NodePool -> disrupting node sets
}

func (r budgetDiffReference) equal(o budgetDiffReference) bool {
	for reason, s := range r.stats {
		if !maps.Equal(s[0], o.stats[reason][0]) || !maps.Equal(s[1], o.stats[reason][1]) {
			return false
		}
	}
	return maps.EqualFunc(r.ids, o.ids, budgetDiffIDsEqual)
}

func budgetDiffIDsEqual(a, b state.DisruptingNodeIDs) bool {
	return a.Total == b.Total && a.Marked.Equal(b.Marked) && a.Rebooting.Equal(b.Rebooting) && a.NotReady.Equal(b.NotReady)
}

// newBudgetDiffReference computes the counts with nodePoolStatsFromNodes over a deep copy of every node, and the node
// sets from the same copy.
func newBudgetDiffReference(cluster *state.Cluster) budgetDiffReference {
	nodes := cluster.DeepCopyNodes()
	ref := budgetDiffReference{stats: map[v1.DisruptionReason][2]map[string]int{}, ids: map[string]state.DisruptingNodeIDs{}}
	for _, reason := range budgetDiffReasons {
		numNodes, disrupting := nodePoolStatsFromNodes(nodes, reason)
		ref.stats[reason] = [2]map[string]int{numNodes, disrupting}
	}
	for _, n := range nodes {
		b, counted := n.DisruptionBudgetContribution()
		if !counted {
			continue
		}
		ids, ok := ref.ids[b.NodePool]
		if !ok {
			ids = state.DisruptingNodeIDs{Marked: sets.New[string](), Rebooting: sets.New[string](), NotReady: sets.New[string]()}
		}
		ids.Total++
		if b.Marked {
			ids.Marked.Insert(n.ProviderID())
		}
		if b.Rebooting {
			ids.Rebooting.Insert(n.ProviderID())
		}
		if b.NotReady {
			ids.NotReady.Insert(n.ProviderID())
		}
		ref.ids[b.NodePool] = ids
	}
	return ref
}

type budgetDiffResult struct {
	sequences, steps, comparisons, mismatches int
	ops                                       map[string]int
	firstMismatches                           []string
	// Steps after which some NodePool had a counted, marked, rebooting or NotReady node, or Unhealthy's disrupting
	// count differed from the other reasons'.
	counted, marked, rebooting, notReady, unhealthyDiffers int
}

func (r *budgetDiffResult) mismatch(format string, args ...any) {
	r.mismatches++
	if len(r.firstMismatches) < 10 {
		r.firstMismatches = append(r.firstMismatches, fmt.Sprintf(format, args...))
	}
}

func budgetDiffCount(b bool) int {
	if b {
		return 1
	}
	return 0
}

// runBudgetDiffSequence applies one seeded random sequence of cluster state mutations to a fresh Cluster and compares
// the aggregate with the from-scratch reference after every step.
func runBudgetDiffSequence(ctx context.Context, seed uint64, steps int, res *budgetDiffResult) {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	kubeClient := fakecr.NewClientBuilder().WithIndex(&corev1.Pod{}, "spec.nodeName", func(o client.Object) []string {
		return []string{o.(*corev1.Pod).Spec.NodeName}
	}).Build()
	cluster := state.NewCluster(clock.NewFakeClock(time.Now()), kubeClient, fake.NewCloudProvider())
	nodes := make([]*budgetDiffNode, 3+r.IntN(6))
	for i := range nodes {
		nodes[i] = newBudgetDiffNode(r, fmt.Sprintf("n%d", i))
	}
	var lastRef budgetDiffReference
	var lastGeneration uint64
	for step := range steps {
		w := nodes[r.IntN(len(nodes))]
		var op string
		switch budgetDiffPick(r, 22, 22, 8, 8, 6, 6, 10, 8, 1) {
		case 0:
			op = "UpdateNodeClaim"
			w.randomizeNodeClaimField(r)
			if r.IntN(3) == 0 {
				w.randomizeNodeClaimField(r)
			}
			cluster.UpdateNodeClaim(w.nodeClaim())
		case 1:
			op = "UpdateNode"
			w.randomizeNodeField(r)
			if r.IntN(3) == 0 {
				w.randomizeNodeField(r)
			}
			Expect(cluster.UpdateNode(ctx, w.node())).To(Succeed())
		case 2:
			op = "DeleteNode"
			cluster.DeleteNode(w.name)
		case 3:
			op = "DeleteNodeClaim"
			cluster.DeleteNodeClaim(w.name)
		case 4:
			op = "ResyncNodeClaim"
			cluster.UpdateNodeClaim(w.nodeClaim())
		case 5:
			op = "ResyncNode"
			Expect(cluster.UpdateNode(ctx, w.node())).To(Succeed())
		case 6, 7:
			// Mark or unmark 1-3 provider ids, including alternate and unknown ones and the name an unmanaged Node
			// without a provider id is keyed by.
			var ids []string
			for range 1 + r.IntN(3) {
				x := nodes[r.IntN(len(nodes))]
				ids = append(ids, []string{x.pid(0), x.pid(1), x.name, "fake:///unknown"}[budgetDiffPick(r, 70, 15, 10, 5)])
			}
			if r.IntN(2) == 0 {
				op = "MarkForDeletion"
				cluster.MarkForDeletion(ids...)
			} else {
				op = "UnmarkForDeletion"
				cluster.UnmarkForDeletion(ids...)
			}
		case 8:
			op = "Reset"
			cluster.Reset()
		}
		res.ops[op]++
		res.steps++

		ref := newBudgetDiffReference(cluster)
		for _, reason := range budgetDiffReasons {
			want := ref.stats[reason]
			numNodes, disrupting, _ := cluster.DisruptionBudgetStats(reason)
			res.comparisons++
			if !maps.Equal(want[0], numNodes) || !maps.Equal(want[1], disrupting) {
				res.mismatch("seed %d step %d %s, %s: DisruptionBudgetStats %v %v, want %v %v", seed, step, op, reason, numNodes, disrupting, want[0], want[1])
			}
		}
		for _, nodePool := range append(budgetDiffNodePools, "unknown") {
			want, ok := ref.ids[nodePool]
			if !ok {
				want = state.DisruptingNodeIDs{Marked: sets.New[string](), Rebooting: sets.New[string](), NotReady: sets.New[string]()}
			}
			got, _ := cluster.DisruptionBudgetNodeIDs(nodePool)
			res.comparisons++
			if !budgetDiffIDsEqual(want, got) {
				res.mismatch("seed %d step %d %s, NodePool %q: DisruptionBudgetNodeIDs %+v, want %+v", seed, step, op, nodePool, got, want)
			}
		}
		generation := cluster.DisruptionBudgetGeneration()
		res.comparisons++
		if generation < lastGeneration {
			res.mismatch("seed %d step %d %s: generation went from %d to %d", seed, step, op, lastGeneration, generation)
		}
		if step > 0 && generation == lastGeneration && !ref.equal(lastRef) {
			res.mismatch("seed %d step %d %s: the counts changed but the generation stayed %d", seed, step, op, generation)
		}
		lastRef, lastGeneration = ref, generation

		var marked, rebooting, notReady bool
		for _, ids := range ref.ids {
			marked = marked || ids.Marked.Len() > 0
			rebooting = rebooting || ids.Rebooting.Len() > 0
			notReady = notReady || ids.NotReady.Len() > 0
		}
		res.counted += budgetDiffCount(len(ref.ids) > 0)
		res.marked += budgetDiffCount(marked)
		res.rebooting += budgetDiffCount(rebooting)
		res.notReady += budgetDiffCount(notReady)
		res.unhealthyDiffers += budgetDiffCount(!maps.Equal(ref.stats[v1.DisruptionReasonDrifted][1], ref.stats[v1.DisruptionReasonUnhealthy][1]))
	}
	res.sequences++
}

var _ = Describe("Disruption Budget Aggregate", func() {
	It("should match the counts and node sets computed from scratch after every cluster state mutation", func() {
		seed := *budgetDiffSeed
		if seed == 0 {
			seed = rand.Uint64()
		}
		res := &budgetDiffResult{ops: map[string]int{}}
		for i := range *budgetDiffSequences {
			runBudgetDiffSequence(ctx, seed+uint64(i), *budgetDiffSteps, res)
		}
		GinkgoWriter.Printf("disruption budget differential: seed=%d sequences=%d steps=%d comparisons=%d mismatches=%d\n",
			seed, res.sequences, res.steps, res.comparisons, res.mismatches)
		GinkgoWriter.Printf("coverage (steps): counted=%d marked=%d rebooting=%d notReady=%d unhealthyDiffers=%d ops=%v\n",
			res.counted, res.marked, res.rebooting, res.notReady, res.unhealthyDiffers, res.ops)
		Expect(res.firstMismatches).To(BeEmpty(), "%d mismatches (seed %d)", res.mismatches, seed)
	})
})
