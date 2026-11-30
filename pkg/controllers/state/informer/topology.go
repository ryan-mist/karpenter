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

package informer

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/karpenter/pkg/state/topology"
)

// TopologyController feeds a topology.State in index mode from event handlers on the manager's Pod and Node
// informers. Unlike the state reconcilers, the handlers see every change as the informer cache applies it, so the
// State's index matches what a List or Get from the cache would return. It doesn't reconcile anything.
//
// The handlers run on every replica, leader or not: the shared informers aren't leader-elected. A standby's State
// is warm when it's elected, at the cost of maintaining the index (its memory and its handlers' CPU) while standing
// by.
type TopologyController struct {
	topology *topology.State
}

// NewTopologyController returns the feed of the State.
func NewTopologyController(ts *topology.State) *TopologyController {
	return &TopologyController{topology: ts}
}

func (c *TopologyController) Name() string {
	return "state.topology"
}

// Register adds the handlers to the manager's Pod and Node informers and tells the State it has synced once both
// have delivered their initial lists to the handlers.
func (c *TopologyController) Register(ctx context.Context, m manager.Manager) error {
	handlers := []struct {
		obj     client.Object
		handler toolscache.ResourceEventHandler
	}{
		{obj: &corev1.Pod{}, handler: podHandler(c.topology)},
		{obj: &corev1.Node{}, handler: nodeHandler(c.topology)},
	}
	var synced []func() bool
	for _, h := range handlers {
		informer, err := m.GetCache().GetInformer(ctx, h.obj)
		if err != nil {
			return fmt.Errorf("getting informer for %T, %w", h.obj, err)
		}
		registration, err := informer.AddEventHandler(h.handler)
		if err != nil {
			return fmt.Errorf("adding topology event handler for %T, %w", h.obj, err)
		}
		synced = append(synced, registration.HasSynced)
	}
	c.topology.SetSynced(func() bool {
		for _, fn := range synced {
			if !fn() {
				return false
			}
		}
		return true
	})
	return nil
}

// topologyFeed is the write side of topology.State that the handlers call
type topologyFeed interface {
	UpdatePod(*corev1.Pod)
	DeletePod(types.UID)
	UpdateNode(*corev1.Node)
	DeleteNode(string)
}

// tombstone returns the object of a delete event, which is wrapped in a DeletedFinalStateUnknown if the watch missed
// the delete
func tombstone[T any](obj any) (T, bool) {
	if d, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	o, ok := obj.(T)
	return o, ok
}

func podHandler(ts topologyFeed) toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if pod, ok := obj.(*corev1.Pod); ok {
				ts.UpdatePod(pod)
			}
		},
		UpdateFunc: func(oldObj, newObj any) {
			pod, ok := newObj.(*corev1.Pod)
			if !ok {
				return
			}
			// a relist can replace a pod with another pod of the same name
			if old, ok := oldObj.(*corev1.Pod); ok && old.UID != pod.UID {
				ts.DeletePod(old.UID)
			}
			ts.UpdatePod(pod)
		},
		DeleteFunc: func(obj any) {
			if pod, ok := tombstone[*corev1.Pod](obj); ok {
				ts.DeletePod(pod.UID)
			}
		},
	}
}

func nodeHandler(ts topologyFeed) toolscache.ResourceEventHandler {
	return toolscache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if node, ok := obj.(*corev1.Node); ok {
				ts.UpdateNode(node)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if node, ok := newObj.(*corev1.Node); ok {
				ts.UpdateNode(node)
			}
		},
		DeleteFunc: func(obj any) {
			if node, ok := tombstone[*corev1.Node](obj); ok {
				ts.DeleteNode(node.Name)
			}
		},
	}
}
