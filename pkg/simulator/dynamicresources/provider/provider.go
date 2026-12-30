/*
Copyright 2024 The Kubernetes Authors.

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

package provider

import (
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/client-go/informers"
	resourceapilisters "k8s.io/client-go/listers/resource/v1"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
)

// Provider provides DRA-related objects.
type Provider struct {
	resourceClaims   allObjectsLister[*resourceapi.ResourceClaim]
	resourceSlices   allObjectsLister[*resourceapi.ResourceSlice]
	deviceClasses    allObjectsLister[*resourceapi.DeviceClass]
	deviceTaintRules allObjectsLister[*resourceapi.DeviceTaintRule]
}

// ProviderOption configures a Provider created by NewProviderFromInformers.
type ProviderOption func(*providerConfig)

type providerConfig struct {
	deviceTaintRulesEnabled bool
}

// WithDeviceTaintRules controls whether NewProviderFromInformers registers a DeviceTaintRule informer.
// When disabled, DeviceTaintRules are not watched and snapshots contain no taint rules.
func WithDeviceTaintRules(enabled bool) ProviderOption {
	return func(c *providerConfig) {
		c.deviceTaintRulesEnabled = enabled
	}
}

// NewProviderFromInformers returns a new Provider which uses InformerFactory listers to list the DRA resources.
// By default, it registers informers for ResourceClaims, ResourceSlices, DeviceClasses, and DeviceTaintRules.
// Pass WithDeviceTaintRules(false) when the cluster does not serve resource.k8s.io/v1 DeviceTaintRules.
func NewProviderFromInformers(informerFactory informers.SharedInformerFactory, opts ...ProviderOption) *Provider {
	cfg := providerConfig{
		deviceTaintRulesEnabled: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	claims := &allObjectsApiLister[resourceapilisters.ResourceClaimLister, *resourceapi.ResourceClaim]{apiLister: informerFactory.Resource().V1().ResourceClaims().Lister()}
	slices := &allObjectsApiLister[resourceapilisters.ResourceSliceLister, *resourceapi.ResourceSlice]{apiLister: informerFactory.Resource().V1().ResourceSlices().Lister()}
	devices := &allObjectsApiLister[resourceapilisters.DeviceClassLister, *resourceapi.DeviceClass]{apiLister: informerFactory.Resource().V1().DeviceClasses().Lister()}
	var taintRules allObjectsLister[*resourceapi.DeviceTaintRule]
	if cfg.deviceTaintRulesEnabled {
		taintRules = &allObjectsApiLister[resourceapilisters.DeviceTaintRuleLister, *resourceapi.DeviceTaintRule]{apiLister: informerFactory.Resource().V1().DeviceTaintRules().Lister()}
	}
	return NewProvider(claims, slices, devices, taintRules)
}

// NewProvider returns a new Provider which uses the provided listers to list the DRA resources.
func NewProvider(claims allObjectsLister[*resourceapi.ResourceClaim], slices allObjectsLister[*resourceapi.ResourceSlice], classes allObjectsLister[*resourceapi.DeviceClass], taintRules allObjectsLister[*resourceapi.DeviceTaintRule]) *Provider {
	return &Provider{
		resourceClaims:   claims,
		resourceSlices:   slices,
		deviceClasses:    classes,
		deviceTaintRules: taintRules,
	}
}

// Snapshot returns a snapshot of all DRA resources at a ~single point in time.
func (p *Provider) Snapshot() (*drasnapshot.Snapshot, error) {
	claims, err := p.resourceClaims.ListAll()
	if err != nil {
		return nil, err
	}
	claimMap := make(map[drasnapshot.ResourceClaimId]*resourceapi.ResourceClaim)
	for _, claim := range claims {
		// The lister returns objects shared with the informer cache, which are meant to be
		// read-only. The snapshot's base layer can be mutated in place before the first Fork(),
		// so it needs to own its own copies rather than the informer's.
		claimMap[drasnapshot.GetClaimId(claim)] = claim.DeepCopy()
	}

	slices, err := p.resourceSlices.ListAll()
	if err != nil {
		return nil, err
	}
	slicesMap := make(map[string][]*resourceapi.ResourceSlice)
	var nonNodeLocalSlices []*resourceapi.ResourceSlice
	for _, slice := range slices {
		if slice.Spec.NodeName == nil || *slice.Spec.NodeName == "" {
			nonNodeLocalSlices = append(nonNodeLocalSlices, slice)
		} else {
			slicesMap[*slice.Spec.NodeName] = append(slicesMap[*slice.Spec.NodeName], slice)
		}
	}

	classes, err := p.deviceClasses.ListAll()
	if err != nil {
		return nil, err
	}
	classMap := make(map[string]*resourceapi.DeviceClass)
	for _, class := range classes {
		classMap[class.Name] = class
	}

	var taintRules []*resourceapi.DeviceTaintRule
	if p.deviceTaintRules != nil {
		taintRules, err = p.deviceTaintRules.ListAll()
		if err != nil {
			return nil, err
		}
	}

	return drasnapshot.NewSnapshot(claimMap, slicesMap, nonNodeLocalSlices, classMap, taintRules...), nil
}
