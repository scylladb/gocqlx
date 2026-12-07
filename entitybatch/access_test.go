// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package entitybatch

import (
	"context"
	"reflect"
	"testing"

	"github.com/gocql/gocql"

	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/table"
)

func accessMetadata() []table.Metadata {
	return []table.Metadata{
		{Name: "access_people", Columns: []string{"id", "name", "value"}, PartKey: []string{"id"}},
		{Name: "access_names", Columns: []string{"id", "name", "value"}, PartKey: []string{"name"}, SortKey: []string{"id"}},
	}
}

func accessCallbacks() Callbacks {
	return Callbacks{
		Entity:      func() interface{} { return &struct{}{} },
		Entities:    func() interface{} { return &[]struct{}{} },
		Batch:       func(...interface{}) interface{} { return struct{}{} },
		Replacement: func(interface{}, interface{}) interface{} { return struct{}{} },
	}
}

func TestAccessValidation(t *testing.T) {
	session := gocqlx.NewSession(&gocql.Session{})
	if _, err := NewBatchAccess(gocqlx.Session{}, accessMetadata(), accessCallbacks().Batch); err == nil {
		t.Fatal("nil session accepted")
	}
	if _, err := NewBatchAccess(session, accessMetadata(), nil); err == nil {
		t.Fatal("nil batch callback accepted")
	}
	if _, err := NewBatchAccess(session, nil, accessCallbacks().Batch); err == nil {
		t.Fatal("empty metadata accepted")
	}
	for _, field := range []string{"Entity", "Entities", "Replacement", "Batch"} {
		callbacks := accessCallbacks()
		v := reflect.ValueOf(&callbacks).Elem().FieldByName(field)
		v.Set(reflect.Zero(v.Type()))
		if _, err := NewSingleEntityAccess(session, accessMetadata(), callbacks); err == nil {
			t.Fatalf("nil %s callback accepted", field)
		}
	}
}

func TestAccessUpdateOwnership(t *testing.T) {
	session := gocqlx.Session{Session: &gocql.Session{}}
	metadata := accessMetadata()
	multi, err := NewBatchAccess(session, metadata, accessCallbacks().Batch)
	if err != nil {
		t.Fatal(err)
	}
	if multi.session.Mapper != gocqlx.DefaultMapper {
		t.Fatal("missing mapper default was not supplied")
	}
	want := []string{"access_people.name", "access_people.value", "access_people.id", "access_names.value", "access_names.name", "access_names.id"}
	if !reflect.DeepEqual(multi.update.Names, want) {
		t.Fatalf("independent entity update names: got %v, want %v", multi.update.Names, want)
	}
	single, err := NewSingleEntityAccess(session, metadata, accessCallbacks())
	if err != nil {
		t.Fatal(err)
	}
	want = []string{"access_people.value", "access_people.id", "access_names.value", "access_names.name", "access_names.id"}
	if !reflect.DeepEqual(single.update.Names, want) {
		t.Fatalf("single entity update names: got %v, want %v", single.update.Names, want)
	}
	metadata[0].Name = "changed"
	multi.Tables()[0].Metadata().Columns[0] = "changed"
	if multi.Tables()[0].Name() != "access_people" || multi.Tables()[0].Metadata().Columns[0] != "id" {
		t.Fatal("access tables retain caller aliases")
	}
}

func TestAccessRejectsInvalidCallsWithoutExecution(t *testing.T) {
	ctx := context.Background()
	session := gocqlx.NewSession(&gocql.Session{})
	a, err := NewSingleEntityAccess(session, accessMetadata(), accessCallbacks())
	if err != nil {
		t.Fatal(err)
	}
	for _, arg := range []interface{}{nil, (*struct{})(nil), 1, []int{}, map[string]interface{}(nil)} {
		if _, err := a.query(ctx, Operation{}, arg); err == nil {
			t.Fatalf("invalid binding accepted: %#v", arg)
		}
	}
	arg := struct {
		Person *struct{ ID int } `db:"person"`
	}{}
	if _, err := a.query(ctx, Operation{Names: []string{"person.id"}}, arg); err == nil {
		t.Fatal("nil nested binding accepted")
	}
	//nolint:staticcheck // Deliberately verify rejection of a malformed caller context.
	if _, err := a.query(nil, Operation{}, struct{}{}); err == nil {
		t.Fatal("nil context accepted")
	}
	if err := a.ExecuteStatement(ctx, "  "); err == nil {
		t.Fatal("empty statement accepted")
	}
	//nolint:staticcheck // Deliberately verify rejection of a malformed caller context.
	if err := a.ExecuteStatement(nil, "SELECT * FROM access_people"); err == nil {
		t.Fatal("nil statement context accepted")
	}
	for _, count := range []int{-1, 2} {
		if _, err := a.FindByPartKeyAndSortKey(ctx, "access_names", count, struct{}{}); err == nil {
			t.Fatalf("invalid clustering count %d accepted", count)
		}
	}
	if _, err := a.FindByPartKey(ctx, "missing", struct{}{}); err == nil {
		t.Fatal("unknown table accepted")
	}
	if a.tableName("") != "access_people" {
		t.Fatal("empty table name should select base table")
	}
	a.callbacks.Entity = func() interface{} { return (*struct{})(nil) }
	if _, err := a.Read(ctx, struct{}{}); err == nil {
		t.Fatal("nil result factory accepted")
	}
	a.callbacks.Entities = func() interface{} { return struct{}{} }
	if _, err := a.SelectAll(ctx); err == nil {
		t.Fatal("non-slice result factory accepted")
	}
	keyOnly, err := NewBatchAccess(session, []table.Metadata{{Name: "key_only", Columns: []string{"id"}, PartKey: []string{"id"}}}, accessCallbacks().Batch)
	if err != nil {
		t.Fatal(err)
	}
	if err := keyOnly.Update(ctx); err == nil {
		t.Fatal("key-only update accepted")
	}
}
