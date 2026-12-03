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

package config

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	scheduler_config "k8s.io/kubernetes/pkg/scheduler/apis/config"
)

const (
	// schedulerConfigDefault is logged in place of *KubeSchedulerConfiguration
	// when --scheduler-config-file isn't set.
	schedulerConfigDefault = "default"
	// schedulerConfigCustom is logged in place of *KubeSchedulerConfiguration
	// when it was loaded from --scheduler-config-file.
	schedulerConfigCustom = "custom (--scheduler-config-file)"
)

var (
	schedulerConfigType = reflect.TypeOf((*scheduler_config.KubeSchedulerConfiguration)(nil))
	durationType        = reflect.TypeOf(time.Duration(0))
	timeType            = reflect.TypeOf(time.Time{})
)

// LoggableAutoscalingOptions is AutoscalingOptions that can be passed as a
// value to structured logging calls. Passing AutoscalingOptions directly makes
// loggers encode it as JSON, which prints durations as nanoseconds,
// SchedulerConfig as the whole scheduler config (or null), and interface
// fields as {}.
//
// In the logged value SchedulerConfig only says whether a custom scheduler
// config is used, and non-serializable fields (interfaces, funcs, chans, ...)
// are left out.
type LoggableAutoscalingOptions AutoscalingOptions

// logField is a single logged field. value is a converted leaf value, a
// []logField for a nested struct, []any for a slice/array, or map[string]any
// for a map.
type logField struct {
	name  string
	value any
}

// visitKey identifies a visited pointer, slice, or map during recursive
// traversal. Including the reflect.Type avoids false cycle detection when a
// pointer to a struct shares the same address as a pointer to its offset-0 field.
type visitKey struct {
	ptr uintptr
	typ reflect.Type
}

// String implements fmt.Stringer, used by loggers preferring text output.
func (o LoggableAutoscalingOptions) String() string {
	var b strings.Builder
	writeLogValue(&b, o.logFields())
	return b.String()
}

// MarshalLog implements logr.Marshaler, used by loggers preferring structured output.
func (o LoggableAutoscalingOptions) MarshalLog() any {
	return toJSONValue(o.logFields())
}

func (o LoggableAutoscalingOptions) logFields() []logField {
	return structLogFields(reflect.ValueOf(AutoscalingOptions(o)), make(map[visitKey]bool))
}

// structLogFields returns the exported fields of the struct v in declaration
// order, recursively converting nested values and skipping unserializable ones.
func structLogFields(v reflect.Value, seen map[visitKey]bool) []logField {
	fields := make([]logField, 0, v.NumField())
	for i := 0; i < v.NumField(); i++ {
		field := v.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		if val, ok := loggableValue(v.Field(i), seen); ok {
			fields = append(fields, logField{name: field.Name, value: val})
		}
	}
	return fields
}

func loggableValue(v reflect.Value, seen map[visitKey]bool) (any, bool) {
	if !v.IsValid() {
		return nil, true
	}
	switch v.Type() {
	case schedulerConfigType:
		if v.IsNil() {
			return schedulerConfigDefault, true
		}
		return schedulerConfigCustom, true
	case durationType:
		return v.Interface().(time.Duration).String(), true
	case timeType:
		return v.Interface(), true
	}

	switch v.Kind() {
	case reflect.Interface, reflect.Func, reflect.Chan, reflect.UnsafePointer, reflect.Complex64, reflect.Complex128:
		return nil, false
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return strconv.FormatFloat(f, 'g', -1, v.Type().Bits()), true
		}
		return v.Interface(), true
	case reflect.Pointer:
		if v.IsNil() {
			return nil, true
		}
		key := visitKey{ptr: v.Pointer(), typ: v.Type()}
		if seen[key] {
			return nil, false
		}
		seen[key] = true
		defer delete(seen, key)
		return loggableValue(v.Elem(), seen)
	case reflect.Struct:
		return structLogFields(v, seen), true
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice {
			if v.IsNil() {
				return []any(nil), true
			}
			if v.Len() > 0 {
				key := visitKey{ptr: v.Pointer(), typ: v.Type()}
				if seen[key] {
					return nil, false
				}
				seen[key] = true
				defer delete(seen, key)
			}
		}
		out := make([]any, 0, v.Len())
		for i := 0; i < v.Len(); i++ {
			if elem, ok := loggableValue(v.Index(i), seen); ok {
				out = append(out, elem)
			}
		}
		return out, true
	case reflect.Map:
		if v.IsNil() {
			return map[string]any(nil), true
		}
		if v.Len() > 0 {
			key := visitKey{ptr: v.Pointer(), typ: v.Type()}
			if seen[key] {
				return nil, false
			}
			seen[key] = true
			defer delete(seen, key)
		}
		out := make(map[string]any, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			if val, ok := loggableValue(iter.Value(), seen); ok {
				out[fmt.Sprint(iter.Key().Interface())] = val
			}
		}
		return out, true
	default:
		return v.Interface(), true
	}
}

// writeLogValue writes a converted value in the same format as fmt's %+v.
func writeLogValue(b *strings.Builder, v any) {
	switch val := v.(type) {
	case []logField:
		b.WriteByte('{')
		for i, f := range val {
			if i > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(f.name)
			b.WriteByte(':')
			writeLogValue(b, f.value)
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				b.WriteByte(' ')
			}
			writeLogValue(b, elem)
		}
		b.WriteByte(']')
	case map[string]any:
		b.WriteString("map[")
		for i, k := range slices.Sorted(maps.Keys(val)) {
			if i > 0 {
				b.WriteByte(' ')
			}
			b.WriteString(k)
			b.WriteByte(':')
			writeLogValue(b, val[k])
		}
		b.WriteByte(']')
	default:
		_, _ = fmt.Fprintf(b, "%+v", val)
	}
}

func toJSONValue(v any) any {
	switch val := v.(type) {
	case []logField:
		m := make(map[string]any, len(val))
		for _, f := range val {
			m[f.name] = toJSONValue(f.value)
		}
		return m
	case []any:
		if val == nil {
			return nil
		}
		out := make([]any, len(val))
		for i, elem := range val {
			out[i] = toJSONValue(elem)
		}
		return out
	case map[string]any:
		if val == nil {
			return nil
		}
		m := make(map[string]any, len(val))
		for k, elem := range val {
			m[k] = toJSONValue(elem)
		}
		return m
	default:
		return val
	}
}
