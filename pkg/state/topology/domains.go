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

package topology

import (
	corev1 "k8s.io/api/core/v1"
)

// domainID identifies a domain of one topology key within a simulation. IDs are dense and start at 0, so counts and
// masks are indexed by them.
type domainID uint32

// domainDict interns the domains of one topology key. Each simulation has its own dictionaries (domainDicts), so a
// simulation's IDs and representation never depend on what other simulations saw. Domains are only added, by the
// simulation's single writer; lookups are safe for concurrent readers when nothing is being added.
type domainDict struct {
	names []string
	ids   map[string]domainID
}

func newDomainDict() *domainDict {
	return &domainDict{ids: map[string]domainID{}}
}

// intern returns the ID of the domain, adding it if it's new.
func (d *domainDict) intern(name string) domainID {
	if id, ok := d.ids[name]; ok {
		return id
	}
	id := domainID(len(d.names)) //nolint:gosec // a simulation has far fewer than 2^32 domains of one key
	d.ids[name] = id
	d.names = append(d.names, name)
	return id
}

// lookup returns the ID of the domain, if the dictionary has it.
func (d *domainDict) lookup(name string) (domainID, bool) {
	id, ok := d.ids[name]
	return id, ok
}

// name returns the name of the domain.
func (d *domainDict) name(id domainID) string {
	return d.names[id]
}

// len returns the number of domains.
func (d *domainDict) len() int {
	return len(d.names)
}

// domainDicts are a simulation's dictionaries, by topology key.
type domainDicts map[string]*domainDict

// get returns the dictionary of the topology key, creating it if needed.
func (d domainDicts) get(topologyKey string) *domainDict {
	if dict, ok := d[topologyKey]; ok {
		return dict
	}
	dict := newDomainDict()
	d[topologyKey] = dict
	return dict
}

// isDenseKey reports whether the key's domains are interned and counted densely by domainID: every key except
// kubernetes.io/hostname, whose domains are as many as the nodes and are counted sparsely by name. The choice only
// depends on the key.
func isDenseKey(topologyKey string) bool {
	return topologyKey != corev1.LabelHostname
}
