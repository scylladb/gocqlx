// Copyright (C) 2017 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package gocqlx

import (
	"reflect"
	"testing"

	"github.com/gocql/gocql"
	"github.com/google/go-cmp/cmp"
)

func TestCompileQuery(t *testing.T) {
	table := []struct {
		Q, R string
		V    []string
	}{
		// Basic test for named parameters, invalid char ',' terminating
		{
			Q: `INSERT INTO foo (a,b,c,d) VALUES (:name, :age, :first, :last)`,
			R: `INSERT INTO foo (a,b,c,d) VALUES (?, ?, ?, ?)`,
			V: []string{"name", "age", "first", "last"},
		},
		// This query tests a named parameter ending the string as well as numbers
		{
			Q: `SELECT * FROM a WHERE first_name=:name1 AND last_name=:name2`,
			R: `SELECT * FROM a WHERE first_name=? AND last_name=?`,
			V: []string{"name1", "name2"},
		},
		{
			Q: `SELECT "::foo" FROM a WHERE first_name=:name1 AND last_name=:name2`,
			R: `SELECT ":foo" FROM a WHERE first_name=? AND last_name=?`,
			V: []string{"name1", "name2"},
		},
		{
			Q: `SELECT 'a::b::c' || first_name, '::::ABC::_::' FROM person WHERE first_name=:first_name AND last_name=:last_name`,
			R: `SELECT 'a:b:c' || first_name, '::ABC:_:' FROM person WHERE first_name=? AND last_name=?`,
			V: []string{"first_name", "last_name"},
		},
		/* This unicode awareness test sadly fails, because of our byte-wise worldview.
		 * We could certainly iterate by Rune instead, though it's a great deal slower,
		 * it's probably the RightWay(tm)
		{
			Q: `INSERT INTO foo (a,b,c,d) VALUES (:あ, :b, :キコ, :名前)`,
			R: `INSERT INTO foo (a,b,c,d) VALUES (?, ?, ?, ?)`,
		},
		*/
	}

	for _, test := range table {
		qr, names, err := CompileNamedQuery([]byte(test.Q))
		if err != nil {
			t.Error(err)
		}
		if qr != test.R {
			t.Error("expected", test.R, "got", qr)
		}
		if diff := cmp.Diff(names, test.V); diff != "" {
			t.Error("names mismatch", diff)
		}
	}
}

func TestQueryxBindStruct(t *testing.T) {
	v := &struct {
		Name  string
		Age   int
		First string
		Last  string
	}{
		Name:  "name",
		Age:   30,
		First: "first",
		Last:  "last",
	}

	t.Run("simple", func(t *testing.T) {
		names := []string{"name", "age", "first", "last"}
		args, err := Query(nil, names).bindStructArgs(v, nil)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 30, "first", "last"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("with transformer", func(t *testing.T) {
		tr := func(name string, val interface{}) interface{} {
			if name == "age" {
				return 42
			}
			return val
		}

		names := []string{"name", "age", "first", "last"}
		args, err := Query(nil, names).WithBindTransformer(tr).bindStructArgs(v, nil)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 42, "first", "last"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("error", func(t *testing.T) {
		names := []string{"name", "age", "first", "not_found"}
		_, err := Query(nil, names).bindStructArgs(v, nil)
		if err == nil {
			t.Fatal("unexpected error")
		}
	})

	t.Run("fallback", func(t *testing.T) {
		names := []string{"name", "age", "first", "not_found"}
		m := map[string]interface{}{
			"not_found": "last",
		}
		args, err := Query(nil, names).bindStructArgs(v, m)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 30, "first", "last"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("fallback with transformer", func(t *testing.T) {
		tr := func(name string, val interface{}) interface{} {
			if name == "not_found" {
				return "map_found"
			}
			return val
		}

		names := []string{"name", "age", "first", "not_found"}
		m := map[string]interface{}{
			"not_found": "last",
		}
		args, err := Query(nil, names).WithBindTransformer(tr).bindStructArgs(v, m)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 30, "first", "map_found"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("fallback error", func(t *testing.T) {
		names := []string{"name", "age", "first", "not_found", "really_not_found"}
		m := map[string]interface{}{
			"not_found": "last",
		}
		_, err := Query(nil, names).bindStructArgs(v, m)
		if err == nil {
			t.Fatal("unexpected error")
		}
	})
}

func TestQueryxBindMap(t *testing.T) {
	v := map[string]interface{}{
		"name":  "name",
		"age":   30,
		"first": "first",
		"last":  "last",
	}

	t.Run("simple", func(t *testing.T) {
		names := []string{"name", "age", "first", "last"}
		args, err := Query(nil, names).bindMapArgs(v)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 30, "first", "last"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("with transformer", func(t *testing.T) {
		tr := func(name string, val interface{}) interface{} {
			if name == "age" {
				return 42
			}
			return val
		}

		names := []string{"name", "age", "first", "last"}
		args, err := Query(nil, names).WithBindTransformer(tr).bindMapArgs(v)
		if err != nil {
			t.Fatal(err)
		}

		if diff := cmp.Diff(args, []interface{}{"name", 42, "first", "last"}); diff != "" {
			t.Error("args mismatch", diff)
		}
	})

	t.Run("error", func(t *testing.T) {
		names := []string{"name", "first", "not_found"}
		_, err := Query(nil, names).bindMapArgs(v)
		if err == nil {
			t.Fatal("unexpected error")
		}
	})
}

func TestQueryxAllWrapped(t *testing.T) {
	var (
		gocqlQueryPtr = reflect.TypeOf((*gocql.Query)(nil))
		queryxPtr     = reflect.TypeOf((*Queryx)(nil))
	)

	for i := 0; i < gocqlQueryPtr.NumMethod(); i++ {
		m, ok := queryxPtr.MethodByName(gocqlQueryPtr.Method(i).Name)
		if !ok {
			t.Fatalf("Queryx missing method %s", gocqlQueryPtr.Method(i).Name)
		}

		for j := 0; j < m.Type.NumOut(); j++ {
			if m.Type.Out(j) == gocqlQueryPtr {
				t.Errorf("Queryx method %s not wrapped", m.Name)
			}
		}
	}
}

func TestQueryxProtocolV5Options(t *testing.T) {
	q := Query(new(gocql.Query), []string{"value"})
	got := q.SetKeyspace("test_keyspace").WithNowInSeconds(123).BindMap(map[string]interface{}{"value": 42})
	if got != q {
		t.Fatal("query options must preserve the Queryx wrapper")
	}
	if got.Keyspace() != "test_keyspace" {
		t.Errorf("keyspace = %q, want test_keyspace", got.Keyspace())
	}
	// The driver has no getter for this option.
	now := reflect.ValueOf(got.Query).Elem().FieldByName("nowInSecondsValue")
	if !now.IsValid() {
		t.Fatal("gocql.Query field nowInSecondsValue was not found")
	}
	if now.IsNil() {
		t.Fatal("now-in-seconds option was not forwarded to the query")
	}
	if value := now.Elem().Int(); value != 123 {
		t.Errorf("now-in-seconds = %d, want 123", value)
	}
	if err := got.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestQueryxBindErrorPreventsExecution(t *testing.T) {
	type row struct {
		ID int
	}

	// The query has no session, executing it would panic.
	newQuery := func(t *testing.T) *Queryx {
		t.Helper()
		q := Query(&gocql.Query{}, []string{"id"}).BindMap(map[string]interface{}{"id": 1})
		if err := q.Err(); err != nil {
			t.Fatal(err)
		}
		return q.BindMap(map[string]interface{}{})
	}

	tests := map[string]func(q *Queryx) error{
		"Scan": func(q *Queryx) error {
			var id int
			return q.Scan(&id)
		},
		"ExecCAS": func(q *Queryx) error {
			applied, err := q.ExecCAS()
			if applied {
				t.Error("ExecCAS() reported the query as applied")
			}
			return err
		},
		"Iter Scan": func(q *Queryx) error {
			var id int
			iter := q.Iter()
			if iter.Scan(&id) {
				t.Error("Scan() returned a row")
			}
			return iter.Close()
		},
		"Iter StructScan": func(q *Queryx) error {
			iter := q.Iter()
			if iter.StructScan(&row{}) {
				t.Error("StructScan() returned a row")
			}
			return iter.Close()
		},
		"Iter Scanner": func(q *Queryx) error {
			scanner := q.Iter().Scanner()
			if scanner.Next() {
				t.Error("Next() returned a row")
			}
			return scanner.Err()
		},
		"Iter SliceMap": func(q *Queryx) error {
			rows, err := q.Iter().SliceMap()
			if len(rows) != 0 {
				t.Error("SliceMap() returned rows")
			}
			return err
		},
		"Iter Get": func(q *Queryx) error {
			return q.Iter().StructOnly().Get(&row{})
		},
		"Iter Select": func(q *Queryx) error {
			var rows []row
			return q.Iter().Select(&rows)
		},
	}

	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			q := newQuery(t)
			if q.Err() == nil {
				t.Fatal("expected a binding error")
			}
			if err := run(q); err != q.Err() {
				t.Errorf("got error %v, expected %v", err, q.Err())
			}
		})
	}
}
