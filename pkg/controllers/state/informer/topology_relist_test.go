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

// The topology feed's handlers driven by a real client-go SharedIndexInformer whose watch breaks (410 Gone), so that
// it relists: deletes the watch missed arrive as DeletedFinalStateUnknown, and a same-name pod with a new UID arrives
// as Update(old, new). Neither happens with an ordinary watch, so the envtest spec can't reach them. (From ts-review3.)
//
// The fake ListWatch declares that it doesn't support watch-list semantics: with client-go's WatchListClient gate on
// (the default since 0.36) the reflector would otherwise wait for an initial-events bookmark this server never sends.

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	toolscache "k8s.io/client-go/tools/cache"
)

type recFeed struct {
	mu    sync.Mutex
	pods  map[types.UID]string // uid -> nodeName/labels
	nodes map[string]string
}

func (f *recFeed) UpdatePod(p *corev1.Pod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pods[p.UID] = p.Spec.NodeName + "/" + p.Labels["app"]
}
func (f *recFeed) DeletePod(uid types.UID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.pods, uid)
}
func (f *recFeed) UpdateNode(n *corev1.Node) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nodes[n.Name] = n.Labels["zone"]
}
func (f *recFeed) DeleteNode(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.nodes, name)
}

// server is a minimal list/watch backend whose watch the test can break
type server[T runtime.Object] struct {
	mu      sync.Mutex
	rv      int
	objs    map[string]T
	list    func([]T, string) runtime.Object
	watcher *watch.FakeWatcher
	opened  chan struct{}
}

// noWatchList is a ListWatch that doesn't support watch-list semantics (client-go util/watchlist)
type noWatchList struct{ *toolscache.ListWatch }

func (noWatchList) IsWatchListSemanticsUnSupported() bool { return true }

func (s *server[T]) lw() toolscache.ListerWatcher {
	return noWatchList{&toolscache.ListWatch{
		ListFunc: func(metav1.ListOptions) (runtime.Object, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.list(slices.Collect(maps.Values(s.objs)), strconv.Itoa(s.rv)), nil
		},
		WatchFunc: func(metav1.ListOptions) (watch.Interface, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.watcher = watch.NewFakeWithChanSize(100, false)
			select {
			case s.opened <- struct{}{}:
			default:
			}
			return s.watcher, nil
		},
	}}
}

func (s *server[T]) w() *watch.FakeWatcher {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watcher
}

func (s *server[T]) nextRV() string {
	s.rv++
	return strconv.Itoa(s.rv)
}

func gone() *metav1.Status {
	return &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusGone, Reason: metav1.StatusReasonExpired, Message: "too old"}
}

func mkPod(s *server[*corev1.Pod], name, uid, node, app string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(uid), ResourceVersion: s.nextRV(), Labels: map[string]string{"app": app}},
		Spec: corev1.PodSpec{NodeName: node}}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTopologyFeedRelist(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	feed := &recFeed{pods: map[types.UID]string{}, nodes: map[string]string{}}

	ps := &server[*corev1.Pod]{objs: map[string]*corev1.Pod{}, opened: make(chan struct{}, 10), list: func(items []*corev1.Pod, rv string) runtime.Object {
		l := &corev1.PodList{ListMeta: metav1.ListMeta{ResourceVersion: rv}}
		for _, p := range items {
			l.Items = append(l.Items, *p.DeepCopy())
		}
		return l
	}}
	ns := &server[*corev1.Node]{objs: map[string]*corev1.Node{}, opened: make(chan struct{}, 10), list: func(items []*corev1.Node, rv string) runtime.Object {
		l := &corev1.NodeList{ListMeta: metav1.ListMeta{ResourceVersion: rv}}
		for _, n := range items {
			l.Items = append(l.Items, *n.DeepCopy())
		}
		return l
	}}
	ps.objs["a"] = mkPod(ps, "a", "uid-a1", "n1", "web")
	ps.objs["b"] = mkPod(ps, "b", "uid-b", "n1", "web")
	ns.objs["n1"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", ResourceVersion: ns.nextRV(), Labels: map[string]string{"zone": "z1"}}}
	ns.objs["n2"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2", ResourceVersion: ns.nextRV(), Labels: map[string]string{"zone": "z2"}}}

	// a short resync, so that resync Updates (same object) are delivered too
	pi := toolscache.NewSharedIndexInformer(ps.lw(), &corev1.Pod{}, 50*time.Millisecond, toolscache.Indexers{})
	ni := toolscache.NewSharedIndexInformer(ns.lw(), &corev1.Node{}, 50*time.Millisecond, toolscache.Indexers{})
	pr, err := pi.AddEventHandlerWithResyncPeriod(podHandler(feed), 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	nr, err := ni.AddEventHandlerWithResyncPeriod(nodeHandler(feed), 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	go pi.Run(ctx.Done())
	go ni.Run(ctx.Done())
	waitFor(t, "sync", func() bool { return pr.HasSynced() && nr.HasSynced() })
	<-ps.opened
	<-ns.opened

	// while the watch is broken, the server changes: b is deleted, a is replaced by a pod with the same name and a new
	// UID, c is added; node n2 is deleted and n3 added
	ps.mu.Lock()
	delete(ps.objs, "b")
	ps.objs["a"] = mkPod(ps, "a", "uid-a2", "n2", "db")
	ps.objs["c"] = mkPod(ps, "c", "uid-c", "n1", "web")
	ps.mu.Unlock()
	ns.mu.Lock()
	delete(ns.objs, "n2")
	ns.objs["n3"] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n3", ResourceVersion: ns.nextRV(), Labels: map[string]string{"zone": "z3"}}}
	ns.mu.Unlock()
	ps.w().Error(gone())
	ns.w().Error(gone())
	<-ps.opened
	<-ns.opened

	want := func() (map[types.UID]string, map[string]string) {
		wp, wn := map[types.UID]string{}, map[string]string{}
		for _, o := range pi.GetStore().List() {
			p := o.(*corev1.Pod)
			wp[p.UID] = p.Spec.NodeName + "/" + p.Labels["app"]
		}
		for _, o := range ni.GetStore().List() {
			n := o.(*corev1.Node)
			wn[n.Name] = n.Labels["zone"]
		}
		return wp, wn
	}
	waitFor(t, "relist delivered", func() bool {
		wp, wn := want()
		feed.mu.Lock()
		defer feed.mu.Unlock()
		_, relisted := wp["uid-a2"]
		_, n3 := wn["n3"]
		return relisted && n3 && maps.Equal(wp, feed.pods) && maps.Equal(wn, feed.nodes)
	})
	feed.mu.Lock()
	t.Logf("after relist: feed pods %v nodes %v", feed.pods, feed.nodes)
	if _, ok := feed.pods["uid-a1"]; ok {
		t.Errorf("replaced pod's old UID still fed")
	}
	if _, ok := feed.pods["uid-b"]; ok {
		t.Errorf("pod deleted during broken watch still fed (tombstone not handled)")
	}
	if _, ok := feed.nodes["n2"]; ok {
		t.Errorf("node deleted during broken watch still fed")
	}
	feed.mu.Unlock()

	// a normal watch delete after the relist
	ps.mu.Lock()
	c := ps.objs["c"].DeepCopy()
	delete(ps.objs, "c")
	c.ResourceVersion = ps.nextRV()
	ps.mu.Unlock()
	ps.w().Delete(c)
	waitFor(t, "watch delete", func() bool {
		feed.mu.Lock()
		defer feed.mu.Unlock()
		_, ok := feed.pods["uid-c"]
		return !ok
	})
}
