// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package entitybatch

import (
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scylladb/gocqlx/v3/table"
)

func peopleMetadata() []table.Metadata {
	return []table.Metadata{
		{Name: "people", Columns: []string{"id", "name", "age"}, PartKey: []string{"id"}},
		{Name: "people_by_age", Columns: []string{"id", "name", "age"}, PartKey: []string{"age"}, SortKey: []string{"id"}},
	}
}

func newPeopleBatch(t *testing.T) *SingleEntityBatch {
	t.Helper()
	b, err := New(peopleMetadata()...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPrebuiltOperations(t *testing.T) {
	b := newPeopleBatch(t)
	want := map[string]Operation{
		Create: {
			Stmt: "BEGIN BATCH INSERT INTO people (id,name,age) VALUES (?,?,?) ; " +
				"INSERT INTO people_by_age (id,name,age) VALUES (?,?,?) ; APPLY BATCH ",
			Names: []string{"people.id", "people.name", "people.age", "people_by_age.id", "people_by_age.name", "people_by_age.age"},
		},
		Read: {Stmt: "SELECT id,name,age FROM people WHERE id=? ", Names: []string{"id"}},
		Update: {
			Stmt: "BEGIN BATCH UPDATE people SET name=? WHERE id=? ; " +
				"UPDATE people_by_age SET name=? WHERE age=? AND id=? ; APPLY BATCH ",
			Names: []string{"people.name", "people.id", "people_by_age.name", "people_by_age.age", "people_by_age.id"},
		},
		Delete: {
			Stmt:  "BEGIN BATCH DELETE FROM people WHERE id=? ; DELETE FROM people_by_age WHERE age=? AND id=? ; APPLY BATCH ",
			Names: []string{"people.id", "people_by_age.age", "people_by_age.id"},
		},
		"FindByPartKey_people":                    {Stmt: "SELECT id,name,age FROM people WHERE id=? ", Names: []string{"id"}},
		"FindByPartKeyAndSortKey_people_0":        {Stmt: "SELECT id,name,age FROM people WHERE id=? ", Names: []string{"id"}},
		"FindByPartKey_people_by_age":             {Stmt: "SELECT id,name,age FROM people_by_age WHERE age=? ", Names: []string{"age"}},
		"FindByPartKeyAndSortKey_people_by_age_0": {Stmt: "SELECT id,name,age FROM people_by_age WHERE age=? ", Names: []string{"age"}},
		"FindByPartKeyAndSortKey_people_by_age_1": {
			Stmt: "SELECT id,name,age FROM people_by_age WHERE age=? AND id=? ", Names: []string{"age", "id"},
		},
	}
	if !reflect.DeepEqual(b.PrebuiltOperations, want) {
		for name, expected := range want {
			if actual := b.PrebuiltOperations[name]; !reflect.DeepEqual(actual, expected) {
				t.Errorf("%s: got %#v, want %#v", name, actual, expected)
			}
		}
		if len(b.PrebuiltOperations) != len(want) {
			t.Errorf("operation count: got %d, want %d", len(b.PrebuiltOperations), len(want))
		}
	}
}

func TestCompositeKeyLookups(t *testing.T) {
	b, err := New(table.Metadata{
		Name: "Keyspace.Events", Columns: []string{"tenant", "bucket", "day", "id", "value"},
		PartKey: []string{"tenant", "bucket"}, SortKey: []string{"day", "id"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for count, suffix := range []string{"tenant=? AND bucket=? ", "tenant=? AND bucket=? AND day=? ", "tenant=? AND bucket=? AND day=? AND id=? "} {
		op := b.PrebuiltOperations[GenerateFindByPartKeysAndSortKeysOperationName("Keyspace.Events", count)]
		if want := `SELECT tenant,bucket,day,id,value FROM "Keyspace"."Events" WHERE ` + suffix; op.Stmt != want {
			t.Errorf("prefix %d: got %q, want %q", count, op.Stmt, want)
		}
		if want := []string{"tenant", "bucket", "day", "id"}[:2+count]; !reflect.DeepEqual(op.Names, want) {
			t.Errorf("prefix %d: got names %v, want %v", count, op.Names, want)
		}
	}
}

func TestMetadataOwnership(t *testing.T) {
	metadata := peopleMetadata()
	b, err := New(metadata...)
	if err != nil {
		t.Fatal(err)
	}
	before := b.deleteAndCreateAt(time.UnixMicro(100))
	metadata[0].Columns[0] = "bad_column"
	metadata[0].PartKey[0] = "bad_key"
	tables := b.Tables()
	tables[1].Metadata().SortKey[0] = "bad_sort_key"
	tables[0] = nil
	if got := b.Tables()[0].Metadata(); !reflect.DeepEqual(got, peopleMetadata()[0]) {
		t.Fatalf("metadata changed through caller slice: %#v", got)
	}
	// A new instance has the same initial timestamp state and generated operation.
	other := newPeopleBatch(t)
	if got := other.deleteAndCreateAt(time.UnixMicro(100)); !reflect.DeepEqual(got, before) {
		t.Fatalf("unexpected initial operation: %#v", got)
	}
	got := b.deleteAndCreateAt(time.UnixMicro(200))
	if strings.Contains(got.Stmt, "bad_") || strings.Contains(strings.Join(got.Names, ","), "bad_") {
		t.Fatal("metadata mutation affected generation", got)
	}
}

func TestInvalidMetadata(t *testing.T) {
	valid := peopleMetadata()[0]
	for _, metadata := range [][]table.Metadata{
		nil,
		{valid, valid},
		{{Columns: valid.Columns, PartKey: valid.PartKey}},
		{{Name: "x", PartKey: []string{"id"}}},
		{{Name: "x", Columns: []string{"id"}}},
		{{Name: "x", Columns: []string{"id", "id"}, PartKey: []string{"id"}}},
		{{Name: "x", Columns: []string{"id", ""}, PartKey: []string{"id"}}},
		{{Name: "x", Columns: []string{"id"}, PartKey: []string{"missing"}}},
		{{Name: "x", Columns: []string{"id"}, PartKey: []string{"id"}, SortKey: []string{"id"}}},
	} {
		if b, err := New(metadata...); err == nil || b != nil {
			t.Errorf("New(%+v) = (%v, %v), want nil and error", metadata, b, err)
		}
	}
}

func TestKeyOnlyTables(t *testing.T) {
	b, err := New(table.Metadata{Name: "keys", Columns: []string{"id"}, PartKey: []string{"id"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := b.PrebuiltOperations[Update]; ok {
		t.Fatal("key-only table generated an empty SET update")
	}
	metadata := peopleMetadata()
	metadata = append(metadata, table.Metadata{Name: "keys", Columns: []string{"id"}, PartKey: []string{"id"}})
	b, err = New(metadata...)
	if err != nil {
		t.Fatal(err)
	}
	if got := b.PrebuiltOperations[Update].Stmt; strings.Contains(got, "UPDATE keys") || !strings.Contains(got, "UPDATE people SET name=?") {
		t.Fatal("key-only table must be skipped in updates", got)
	}
}

func TestDeleteAndCreateTimestamps(t *testing.T) {
	b := newPeopleBatch(t)
	got := b.deleteAndCreateAt(time.UnixMicro(100))
	want := Operation{
		Stmt: "BEGIN BATCH DELETE FROM people USING TIMESTAMP 100 WHERE id=? ; " +
			"DELETE FROM people_by_age USING TIMESTAMP 100 WHERE age=? AND id=? ; " +
			"INSERT INTO people (id,name,age) VALUES (?,?,?) USING TIMESTAMP 101 ; " +
			"INSERT INTO people_by_age (id,name,age) VALUES (?,?,?) USING TIMESTAMP 101 ; APPLY BATCH ",
		Names: []string{"people_old.id", "people_by_age_old.age", "people_by_age_old.id", "people_new.id", "people_new.name", "people_new.age",
			"people_by_age_new.id", "people_by_age_new.name", "people_by_age_new.age"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
	for _, now := range []int64{100, 99} {
		got = b.deleteAndCreateAt(time.UnixMicro(now))
		want.Stmt = strings.ReplaceAll(want.Stmt, " 100 ", " 102 ")
		want.Stmt = strings.ReplaceAll(want.Stmt, " 101", " 103")
		if now == 99 {
			want.Stmt = strings.ReplaceAll(want.Stmt, " 102 ", " 104 ")
			want.Stmt = strings.ReplaceAll(want.Stmt, " 103", " 105")
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("clock %d: got %#v, want %#v", now, got, want)
		}
	}
	if public := b.GenerateDeleteAndCreateOperation(); len(public.Names) != len(want.Names) || !strings.Contains(public.Stmt, "USING TIMESTAMP") {
		t.Fatal("public wrapper did not generate timestamped operation", public)
	}
}

func TestConcurrentTimestampPairs(t *testing.T) {
	b := newPeopleBatch(t)
	const count = 20
	results := make(chan Operation, count)
	var wg sync.WaitGroup
	for range count {
		wg.Go(func() { results <- b.deleteAndCreateAt(time.UnixMicro(100)) })
	}
	wg.Wait()
	close(results)
	pattern := regexp.MustCompile(`USING TIMESTAMP (\d+)`)
	var timestamps []int
	for op := range results {
		matches := pattern.FindAllStringSubmatch(op.Stmt, -1)
		if len(matches) != 4 || matches[0][1] != matches[1][1] || matches[2][1] != matches[3][1] {
			t.Fatal("invalid phase timestamps", op.Stmt)
		}
		deleteTS, err := strconv.Atoi(matches[0][1])
		if err != nil {
			t.Fatal(err)
		}
		if matches[2][1] != strconv.Itoa(deleteTS+1) {
			t.Fatal("create timestamp must follow delete", op.Stmt)
		}
		timestamps = append(timestamps, deleteTS)
	}
	sort.Ints(timestamps)
	for i, timestamp := range timestamps {
		if want := 100 + 2*i; timestamp != want {
			t.Errorf("timestamp %d: got %d, want %d", i, timestamp, want)
		}
	}
}
