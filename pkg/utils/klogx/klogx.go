/*
Copyright 2018 The Kubernetes Authors.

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

package klogx

import (
	klog "k8s.io/klog/v2"
)

// Quota represents the amount of log lines that can still be printed before suppression starts.
type Quota struct {
	limit int
	left  int
}

// NewLoggingQuota returns a Quota object with limit & left set to the passed value.
func NewLoggingQuota(n int) *Quota {
	return &Quota{n, n}
}

// Left returns how much Quota was left. If it was exceeded, the value will be negative.
func (q *Quota) Left() int {
	return q.left
}

// Reset resets left Quota to initial limit.
func (q *Quota) Reset() {
	q.left = q.limit
}

// V calls klog.V on behalf of the caller and wraps the result into Verbose.
func V(n klog.Level) Verbose {
	// Depth 1 skips this wrapper, so -vmodule is matched against the caller's
	// file rather than klogx.go.
	v := klog.VDepth(1, n)
	return Verbose{
		// Warningf logs through klog.WarningfDepth, which does not check
		// verbosity itself, so record the verbosity decision here.
		enabled: v.Enabled(),
		v:       v,
	}
}

// Verbose is a wrapper for klog.Verbose that implements UpTo and Over.
// It provides a subset of methods exposed by klog.Verbose.
type Verbose struct {
	enabled bool
	v       klog.Verbose
}

func (v Verbose) enable(b bool) Verbose {
	return Verbose{
		enabled: b,
		v:       v.v}
}

// Enabled reports whether logging is enabled for this Verbose wrapper.
func (v Verbose) Enabled() bool {
	return v.enabled && v.v.Enabled()
}

// UpTo calls UpTo from this package if called on true object.
// The returned value is of type Verbose.
func (v Verbose) UpTo(q *Quota) Verbose {
	if v.v.Enabled() {
		q.left--
		return v.enable(q.left >= 0)
	}
	return v.enable(false)
}

// Over calls Over from this package if called on true object.
// The returned value is of type Verbose.
func (v Verbose) Over(q *Quota) Verbose {
	if v.v.Enabled() {
		return v.enable(q.left < 0)
	}
	return v.enable(false)
}

// Infof is a wrapper for klog.Infof that logs if the Quota
// allows for it.
func (v Verbose) Infof(format string, args ...interface{}) {
	if v.enabled {
		// Depth 1 skips this wrapper, so the header shows the caller.
		v.v.InfofDepth(1, format, args...)
	}
}

// Info is a wrapper for klog.Info that logs if the Quota
// allows for it.
func (v Verbose) Info(args ...interface{}) {
	if v.enabled {
		// Depth 1 skips this wrapper, so the log header names the caller.
		v.v.InfoDepth(1, args...)
	}
}

// Warningf is a wrapper for klog.Warningf that logs if the Quota allows for it.
func (v Verbose) Warningf(format string, args ...interface{}) {
	if v.enabled {
		// klog.Verbose does not implement Warningf.
		// Depth 1 skips this wrapper, so the log header names the caller.
		klog.WarningfDepth(1, format, args...)
	}
}
