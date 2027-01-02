// Copyright (C) 2017 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package gocqlx

import (
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/gocql/gocql"
)

func newTestIterWithColumns(t *testing.T, names ...string) *gocql.Iter {
	t.Helper()

	cols := make([]gocql.ColumnInfo, len(names))
	for i, name := range names {
		cols[i] = gocql.ColumnInfo{Name: name}
	}

	raw := new(gocql.Iter)
	metaField := reflect.ValueOf(raw).Elem().FieldByName("meta")
	if !metaField.IsValid() {
		t.Fatal("gocql.Iter field meta was not found")
	}
	colsField := metaField.FieldByName("columns")
	if !colsField.IsValid() {
		t.Fatal("gocql.Iter meta.columns field was not found")
	}
	reflect.NewAt(colsField.Type(), unsafe.Pointer(colsField.UnsafeAddr())).Elem().Set(reflect.ValueOf(cols))
	return raw
}

func TestIterxStructScanStrictFailureDoesNotLeavePartialInit(t *testing.T) {
	t.Run("partial match does not panic on subsequent StructScan", func(t *testing.T) {
		iter := &Iterx{
			Iter:   newTestIterWithColumns(t, "a", "b"),
			Mapper: DefaultMapper,
			strict: true,
		}
		var dst struct {
			A string
		}

		if iter.StructScan(&dst) {
			t.Fatal("expected first StructScan to fail in strict mode")
		}
		if iter.err == nil || !strings.Contains(iter.err.Error(), `missing destination name "b"`) {
			t.Fatalf("unexpected error after first StructScan: %v", iter.err)
		}
		if iter.fields != nil || iter.values != nil {
			t.Fatalf("expected iter.fields and iter.values to remain nil after strict validation failure, got fields=%v values=%v", iter.fields, iter.values)
		}

		// Calling StructScan again must not panic with index out of range and must report the same strict error.
		iter.err = nil
		if iter.StructScan(&dst) {
			t.Fatal("expected second StructScan to fail in strict mode")
		}
		if iter.err == nil || !strings.Contains(iter.err.Error(), `missing destination name "b"`) {
			t.Fatalf("unexpected error after second StructScan: %v", iter.err)
		}
	})

	t.Run("no matching columns does not bypass strict check on subsequent StructScan", func(t *testing.T) {
		iter := &Iterx{
			Iter:   newTestIterWithColumns(t, "x", "y"),
			Mapper: DefaultMapper,
			strict: true,
		}
		var dst struct {
			A string
		}

		if iter.StructScan(&dst) {
			t.Fatal("expected first StructScan to fail in strict mode")
		}
		if iter.err == nil || !strings.Contains(iter.err.Error(), `missing destination name "x"`) {
			t.Fatalf("unexpected error after first StructScan: %v", iter.err)
		}

		iter.err = nil
		if iter.StructScan(&dst) {
			t.Fatal("expected second StructScan to fail in strict mode")
		}
		if iter.err == nil || !strings.Contains(iter.err.Error(), `missing destination name "x"`) {
			t.Fatalf("unexpected error after second StructScan: %v", iter.err)
		}
	})
}
