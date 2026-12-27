// Copyright (C) 2017 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package gocqlx

import (
	"fmt"
	"reflect"

	"github.com/gocql/gocql"
	"github.com/scylladb/go-reflectx"
)

// UDT is a marker interface that needs to be embedded in a struct if you want
// to marshal or unmarshal it as a User Defined Type.
type UDT interface {
	udt()
}

var (
	_ gocql.UDTMarshaler   = udt{}
	_ gocql.UDTUnmarshaler = udt{}
)

type udt struct {
	field  map[string]reflect.Value
	value  reflect.Value
	strict bool
}

func makeUDT(value reflect.Value, mapper *reflectx.Mapper, strict bool) udt {
	return udt{
		value:  value,
		field:  mapper.FieldMap(value),
		strict: strict,
	}
}

func (u udt) MarshalUDT(name string, info gocql.TypeInfo) ([]byte, error) {
	value, ok := u.field[name]
	if ok {
		if !value.IsValid() {
			return nil, nil
		}
		return gocql.Marshal(info, value.Interface())
	}
	if !u.strict {
		return nil, nil
	}
	return nil, fmt.Errorf("missing name %q in %s", name, u.value.Type())
}

func (u udt) UnmarshalUDT(name string, info gocql.TypeInfo, data []byte) error {
	value, ok := u.field[name]
	if ok {
		return gocql.Unmarshal(info, data, value.Addr().Interface())
	}
	if !u.strict {
		return nil
	}
	return fmt.Errorf("missing name %q in %s", name, u.value.Type())
}

// udtWrapValue adds UDT wrapper if needed.
func udtWrapValue(value reflect.Value, mapper *reflectx.Mapper, strict bool) interface{} {
	if value.Type().Implements(autoUDTInterface) {
		return makeUDT(value, mapper, strict)
	}
	return value.Interface()
}

// udtWrapSlice adds UDT wrapper if needed.
func udtWrapSlice(mapper *reflectx.Mapper, strict bool, v []interface{}) []interface{} {
	for i := range v {
		if _, ok := v[i].(UDT); ok && !isNilPointer(v[i]) {
			v[i] = makeUDT(reflect.ValueOf(v[i]), mapper, strict)
		}
	}
	return v
}

// udtWrapArgs adds UDT wrapper to query arguments if needed. The arguments are only read,
// nil pointers and types with their own MarshalUDT are left to the driver.
func udtWrapArgs(mapper *reflectx.Mapper, strict bool, v []interface{}) []interface{} {
	for i := range v {
		if _, ok := v[i].(UDT); !ok || isNilPointer(v[i]) {
			continue
		}
		value := reflect.Indirect(reflect.ValueOf(v[i]))
		// The driver dereferences pointers before it looks for a marshaler, so a method
		// with a pointer receiver doesn't count. Neither does MarshalCQL, it is usually
		// promoted from an embedded struct and doesn't encode the UDT.
		if _, ok := value.Interface().(gocql.UDTMarshaler); ok {
			continue
		}
		v[i] = udt{value: value, field: readOnlyFieldMap(value, mapper), strict: strict}
	}
	return v
}

func isNilPointer(v interface{}) bool {
	value := reflect.ValueOf(v)
	return value.Kind() == reflect.Ptr && value.IsNil()
}

// readOnlyFieldMap is mapper.FieldMap that doesn't allocate nil pointers and maps in value.
// A field below a nil pointer is mapped to the zero reflect.Value.
func readOnlyFieldMap(value reflect.Value, mapper *reflectx.Mapper) map[string]reflect.Value {
	names := mapper.TypeMap(value.Type()).Names
	fields := make(map[string]reflect.Value, len(names))
	for name, info := range names {
		field := value
		for _, i := range info.Index {
			field = reflect.Indirect(field)
			if !field.IsValid() {
				break
			}
			field = field.Field(i)
		}
		fields[name] = field
	}
	return fields
}
