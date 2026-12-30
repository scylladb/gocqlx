//go:build all || integration

// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package entitybatch

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/gocql/gocql"
	"github.com/scylladb/go-reflectx"

	"github.com/scylladb/gocqlx/v3/gocqlxtest"
	"github.com/scylladb/gocqlx/v3/table"
)

type accessPerson struct {
	Key        int    `json:"id"`
	LookupName string `json:"name"`
	Payload    string `json:"value"`
}

func TestSingleEntityAccessIntegration(t *testing.T) {
	ctx := context.Background()
	session := gocqlxtest.CreateSession(t)
	t.Cleanup(session.Close)
	// Different Go field names and tags exercise the caller's custom mapper in
	// input binding, nested callback binding and output scanning.
	session.Mapper = reflectx.NewMapperFunc("json", strings.ToLower)
	for _, stmt := range []string{
		"CREATE TABLE access_people (id int PRIMARY KEY, name text, value text)",
		"CREATE TABLE access_names (id int, name text, value text, PRIMARY KEY (name, id))",
	} {
		if err := session.ExecStmt(stmt); err != nil {
			t.Fatal(err)
		}
	}
	replacements := 0
	callbacks := Callbacks{
		Entity:   func() interface{} { return &accessPerson{} },
		Entities: func() interface{} { return &[]accessPerson{} },
		Batch: func(entities ...interface{}) interface{} {
			p := entities[0].(*accessPerson)
			return struct {
				Base *accessPerson `json:"access_people"`
				View *accessPerson `json:"access_names"`
			}{p, p}
		},
		Replacement: func(oldEntity, newEntity interface{}) interface{} {
			replacements++
			old, current := oldEntity.(*accessPerson), newEntity.(*accessPerson)
			return struct {
				BaseOld *accessPerson `json:"access_people_old"`
				ViewOld *accessPerson `json:"access_names_old"`
				BaseNew *accessPerson `json:"access_people_new"`
				ViewNew *accessPerson `json:"access_names_new"`
			}{old, old, current, current}
		},
	}
	a, err := NewSingleEntityAccess(session, accessMetadata(), callbacks)
	if err != nil {
		t.Fatal(err)
	}
	p := accessPerson{Key: 1, LookupName: "Alice", Payload: "initial"}
	if err := a.Create(ctx, &p); err != nil {
		t.Fatal(err)
	}
	p.Payload = "updated"
	if err := a.Update(ctx, &p); err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		got, err := a.Read(ctx, &p)
		if err != nil || !reflect.DeepEqual(got, &p) {
			t.Fatalf("Read: got %+v, %v; want %+v", got, err, p)
		}
		for _, lookup := range []func() (interface{}, error){
			func() (interface{}, error) { return a.FindByPartKey(ctx, "access_names", &p) },
			func() (interface{}, error) { return a.FindByPartKeyAndSortKey(ctx, "access_names", 0, &p) },
			func() (interface{}, error) { return a.FindByPartKeyAndSortKey(ctx, "access_names", 1, &p) },
			func() (interface{}, error) { return a.FindByPartKey(ctx, "", &p) },
			func() (interface{}, error) { return a.SelectAll(ctx) },
		} {
			rows, err := lookup()
			if err != nil || !reflect.DeepEqual(rows, &[]accessPerson{p}) {
				t.Fatalf("lookup: got %+v, %v; want %+v", rows, err, p)
			}
		}
	}
	check()
	old := p
	p.LookupName = "Alicia"
	p.Payload = "relocated"
	if err := a.UpdateKeys(ctx, &p); err != nil {
		t.Fatal(err)
	}
	check()
	rows, err := a.FindByPartKey(ctx, "access_names", &old)
	if err != nil || len(*rows.(*[]accessPerson)) != 0 {
		t.Fatalf("stale lookup after relocation: %+v, %v", rows, err)
	}
	p.Payload = "same-key replacement"
	if err := a.UpdateKeys(ctx, &p); err != nil {
		t.Fatal(err)
	}
	check()
	old = p
	p.Key = 2
	if err := a.Replace(ctx, &old, &p); err != nil {
		t.Fatal(err)
	}
	check()
	if got, err := a.Read(ctx, &old); got != nil || !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("old base key: got %+v, %v", got, err)
	}
	before := replacements
	if err := a.UpdateKeys(ctx, &accessPerson{Key: 999}); !errors.Is(err, gocql.ErrNotFound) || replacements != before {
		t.Fatalf("missing read must not perform replacement: %v, callback count %d", err, replacements)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := a.Create(canceled, &accessPerson{Key: 100, LookupName: "cancelled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled mutation: %v", err)
	}
	if _, err := a.Read(ctx, &accessPerson{Key: 100}); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("cancelled mutation wrote data: %v", err)
	}
	if _, err := a.SelectAll(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled select: %v", err)
	}
	if err := a.Delete(ctx, &p); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Read(ctx, &p); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("row after delete: %v", err)
	}
	if err := a.ExecuteStatement(ctx, "CREATE TABLE access_extra (id int PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
}

func TestIndependentEntitiesAccessIntegration(t *testing.T) {
	ctx := context.Background()
	session := gocqlxtest.CreateSession(t)
	t.Cleanup(session.Close)
	for _, stmt := range []string{
		"CREATE TABLE access_first (id int PRIMARY KEY, name text, value text)",
		"CREATE TABLE access_second (id int, name text PRIMARY KEY, value text)",
	} {
		if err := session.ExecStmt(stmt); err != nil {
			t.Fatal(err)
		}
	}
	metadata := []table.Metadata{
		{Name: "access_first", Columns: []string{"id", "name", "value"}, PartKey: []string{"id"}},
		{Name: "access_second", Columns: []string{"id", "name", "value"}, PartKey: []string{"name"}},
	}
	type row struct {
		ID          int `db:"id"`
		Name, Value string
	}
	a, err := NewBatchAccess(session, metadata, func(entities ...interface{}) interface{} {
		first, second := entities[0].(*row), entities[1].(*row)
		return map[string]interface{}{
			"access_first.id": first.ID, "access_first.name": first.Name, "access_first.value": first.Value,
			"access_second.id": second.ID, "access_second.name": second.Name, "access_second.value": second.Value,
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	first, second := row{ID: 1, Name: "first", Value: "a"}, row{ID: 2, Name: "second", Value: "b"}
	if err := a.Create(ctx, &first, &second); err != nil {
		t.Fatal(err)
	}
	// The key column of one independent table is mutable in the other.
	first.Name = "renamed"
	second.ID = 3
	if err := a.Update(ctx, &first, &second); err != nil {
		t.Fatal(err)
	}
	for i, want := range []row{first, second} {
		var got row
		if err := a.Tables()[i].GetQuery(session).BindStruct(want).GetRelease(&got); err != nil || got != want {
			t.Fatalf("independent row %d: got %+v, %v; want %+v", i, got, err, want)
		}
	}
	if err := a.Delete(ctx, &first, &second); err != nil {
		t.Fatal(err)
	}
	for i, want := range []row{first, second} {
		var got row
		if err := a.Tables()[i].GetQuery(session).BindStruct(want).GetRelease(&got); !errors.Is(err, gocql.ErrNotFound) {
			t.Fatalf("independent row %d after delete: %v", i, err)
		}
	}
}
