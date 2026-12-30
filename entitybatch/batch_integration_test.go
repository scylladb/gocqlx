//go:build all || integration

// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package entitybatch

import (
	"errors"
	"reflect"
	"testing"

	"github.com/gocql/gocql"

	"github.com/scylladb/gocqlx/v3/gocqlxtest"
	"github.com/scylladb/gocqlx/v3/table"
)

func TestEntityOperationsIntegration(t *testing.T) {
	session := gocqlxtest.CreateSession(t)
	t.Cleanup(session.Close)
	for _, stmt := range []string{
		"CREATE TABLE people (id int PRIMARY KEY, name text, age int)",
		"CREATE TABLE people_by_age (id int, name text, age int, PRIMARY KEY (age, id))",
	} {
		if err := session.ExecStmt(stmt); err != nil {
			t.Fatal(err)
		}
	}
	b := newPeopleBatch(t)
	type person struct {
		ID   int `db:"id"`
		Name string
		Age  int
	}
	type bindings struct {
		People      person `db:"people"`
		PeopleByAge person `db:"people_by_age"`
	}
	exec := func(op Operation, arg interface{}) {
		t.Helper()
		if err := session.Query(op.Stmt, op.Names).BindStruct(arg).ExecRelease(); err != nil {
			t.Fatal(err)
		}
	}
	read := func(want person) {
		t.Helper()
		op := b.PrebuiltOperations[Read]
		var got person
		if err := session.Query(op.Stmt, op.Names).BindStruct(want).GetRelease(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("base row: got %+v, want %+v", got, want)
		}
		op = b.PrebuiltOperations[GenerateFindByPartKeysAndSortKeysOperationName("people_by_age", 1)]
		got = person{}
		if err := session.Query(op.Stmt, op.Names).BindStruct(want).GetRelease(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("lookup row: got %+v, want %+v", got, want)
		}
	}
	p := person{ID: 1, Name: "Alice", Age: 30}
	exec(b.PrebuiltOperations[Create], bindings{p, p})
	read(p)
	p.Name = "Alice Updated"
	exec(b.PrebuiltOperations[Update], bindings{p, p})
	read(p)
	for _, age := range []int{31, 32, 32} {
		old := p
		p.Age = age
		p.Name += "!"
		arg := struct {
			PeopleOld      person `db:"people_old"`
			PeopleByAgeOld person `db:"people_by_age_old"`
			PeopleNew      person `db:"people_new"`
			PeopleByAgeNew person `db:"people_by_age_new"`
		}{old, old, p, p}
		exec(b.GenerateDeleteAndCreateOperation(), arg)
		read(p)
		if age != old.Age {
			op := b.PrebuiltOperations[GenerateFindByPartKeyOperationName("people_by_age")]
			var rows []person
			if err := session.Query(op.Stmt, op.Names).BindStruct(old).SelectRelease(&rows); err != nil {
				t.Fatal(err)
			}
			if len(rows) != 0 {
				t.Fatal("stale lookup rows after key change", rows)
			}
		}
	}
	exec(b.PrebuiltOperations[Delete], bindings{p, p})
	for _, name := range []string{Read, GenerateFindByPartKeysAndSortKeysOperationName("people_by_age", 1)} {
		op := b.PrebuiltOperations[name]
		var got person
		if err := session.Query(op.Stmt, op.Names).BindStruct(p).GetRelease(&got); !errors.Is(err, gocql.ErrNotFound) {
			t.Fatalf("%s after delete: got %v, want ErrNotFound", name, err)
		}
	}
}

func TestCompositeLookupIntegration(t *testing.T) {
	session := gocqlxtest.CreateSession(t)
	t.Cleanup(session.Close)
	if err := session.ExecStmt(`CREATE TABLE composite_lookup (
		tenant int, bucket int, day int, id int, value text,
		PRIMARY KEY ((tenant, bucket), day, id))`); err != nil {
		t.Fatal(err)
	}
	b, err := New(table.Metadata{
		Name: "composite_lookup", Columns: []string{"tenant", "bucket", "day", "id", "value"},
		PartKey: []string{"tenant", "bucket"}, SortKey: []string{"day", "id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, values := range [][]interface{}{{1, 2, 3, 4, "a"}, {1, 2, 3, 5, "b"}, {1, 2, 6, 7, "c"}, {1, 9, 3, 4, "other partition"}} {
		if err := session.Query(`INSERT INTO composite_lookup (tenant,bucket,day,id,value) VALUES (?,?,?,?,?)`, nil).
			Bind(values...).ExecRelease(); err != nil {
			t.Fatal(err)
		}
	}
	for count, want := range [][]string{{"a", "b", "c"}, {"a", "b"}, {"a"}} {
		op := b.PrebuiltOperations[GenerateFindByPartKeysAndSortKeysOperationName("composite_lookup", count)]
		var rows []struct {
			Tenant int
			Bucket int
			Day    int
			ID     int `db:"id"`
			Value  string
		}
		if err := session.Query(op.Stmt, op.Names).BindMap(map[string]interface{}{
			"tenant": 1, "bucket": 2, "day": 3, "id": 4,
		}).SelectRelease(&rows); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, row := range rows {
			got = append(got, row.Value)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("clustering prefix %d: got %v, want %v", count, got, want)
		}
	}
}
