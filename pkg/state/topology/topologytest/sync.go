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

package topologytest

import (
	"context"
	"fmt"
	"os"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/karpenter/pkg/controllers/state"
	"sigs.k8s.io/karpenter/pkg/state/topology"
)

// indexEnv names the environment variable that makes NewState return an index-mode State
const indexEnv = "KARPENTER_TOPOLOGY_STATE"

// Sync loads every pod and node that kubeClient lists into ts through its write verbs and marks it synced, so that
// the next simulations read its index, as if an informer feed had delivered them. It's for a State that nothing else
// feeds: it can't remove facts that a list no longer returns. It does nothing to a State in list mode.
func Sync(ctx context.Context, kubeClient client.Client, ts *topology.State) error {
	if err := newFeed(kubeClient, ts).catchUp(ctx); err != nil {
		return err
	}
	ts.SetSynced(func() bool { return true })
	return nil
}

// NewState returns the topology State for a test suite whose informers don't run: in list mode, or, if the
// environment sets KARPENTER_TOPOLOGY_STATE=index, in index mode. In index mode, every simulation first brings the
// State up to date with kubeClient, adding, updating and deleting the pods and nodes that changed since the previous
// simulation, as an informer feed would have. A list error panics: it's a broken test environment.
func NewState(ctx context.Context, clk clock.Clock, kubeClient client.Client, cluster *state.Cluster) *topology.State {
	if os.Getenv(indexEnv) != "index" {
		return topology.NewState(clk, kubeClient, cluster)
	}
	ts := topology.NewState(clk, kubeClient, cluster, topology.WithIndex(true))
	f := newFeed(kubeClient, ts)
	ts.SetSynced(func() bool {
		indexActive.Do(func() { fmt.Fprintln(os.Stderr, "TOPOLOGY-STATE-INDEX-ACTIVE") })
		if err := f.catchUp(ctx); err != nil {
			panic(err)
		}
		return true
	})
	return ts
}

// indexActive prints once per test binary that a simulation read an index fed by NewState, so a run can show the mode
// was on
var indexActive sync.Once

// feed brings a State up to date with what a client lists
type feed struct {
	kubeClient client.Client
	ts         *topology.State
	mu         sync.Mutex
	// pods and nodes are what the last catchUp fed
	pods  sets.Set[types.UID]
	nodes sets.Set[string]
}

func newFeed(kubeClient client.Client, ts *topology.State) *feed {
	return &feed{kubeClient: kubeClient, ts: ts, pods: sets.New[types.UID](), nodes: sets.New[string]()}
}

// catchUp updates every pod and node the client lists (which costs little for those that didn't change), and deletes
// the ones the last catchUp fed that it no longer lists
func (f *feed) catchUp(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	nodes := &corev1.NodeList{}
	if err := f.kubeClient.List(ctx, nodes); err != nil {
		return err
	}
	pods := &corev1.PodList{}
	if err := f.kubeClient.List(ctx, pods); err != nil {
		return err
	}
	listedNodes := sets.New[string]()
	for i := range nodes.Items {
		f.ts.UpdateNode(&nodes.Items[i])
		listedNodes.Insert(nodes.Items[i].Name)
	}
	listedPods := sets.New[types.UID]()
	for i := range pods.Items {
		f.ts.UpdatePod(&pods.Items[i])
		listedPods.Insert(pods.Items[i].UID)
	}
	for uid := range f.pods.Difference(listedPods) {
		f.ts.DeletePod(uid)
	}
	for name := range f.nodes.Difference(listedNodes) {
		f.ts.DeleteNode(name)
	}
	f.pods, f.nodes = listedPods, listedNodes
	return nil
}
