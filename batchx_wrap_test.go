// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package gocqlx

import (
	"reflect"
	"testing"

	"github.com/gocql/gocql"
)

func TestBatchProtocolV5Options(t *testing.T) {
	b := &Batch{Batch: &gocql.Batch{Type: gocql.LoggedBatch}}
	got := b.SetKeyspace("test_keyspace").WithNowInSeconds(123).Query("INSERT INTO test (value) VALUES (?)", 42)
	if got != b {
		t.Fatal("batch options must preserve the Batch wrapper")
	}
	if got.Keyspace() != "test_keyspace" {
		t.Errorf("keyspace = %q, want test_keyspace", got.Keyspace())
	}
	// The driver has no getter for this option.
	now := reflect.ValueOf(got.Batch).Elem().FieldByName("nowInSeconds")
	if !now.IsValid() {
		t.Fatal("gocql.Batch field nowInSeconds was not found")
	}
	if now.IsNil() {
		t.Fatal("now-in-seconds option was not forwarded to the batch")
	}
	if value := now.Elem().Int(); value != 123 {
		t.Errorf("now-in-seconds = %d, want 123", value)
	}
	if len(got.Entries) != 1 {
		t.Fatalf("batch has %d entries, want 1", len(got.Entries))
	}
}

func TestBatchBindWrapsUDT(t *testing.T) {
	type fullName struct {
		UDT
		FirstName string
	}
	type person struct {
		Name fullName
	}

	var (
		name    = fullName{FirstName: "Ann"}
		textTyp = gocql.NewNativeType(4, gocql.TypeText)
		qry     = Query(&gocql.Query{}, []string{"name"})
	)

	for _, test := range []struct {
		bind func(b *Batch, qry *Queryx) error
		name string
	}{
		{name: "Bind", bind: func(b *Batch, qry *Queryx) error { return b.Bind(qry, name) }},
		{name: "BindStruct", bind: func(b *Batch, qry *Queryx) error { return b.BindStruct(qry, person{Name: name}) }},
		{name: "BindMap", bind: func(b *Batch, qry *Queryx) error {
			return b.BindMap(qry, map[string]interface{}{"name": name})
		}},
		{name: "BindStructMap", bind: func(b *Batch, qry *Queryx) error {
			return b.BindStructMap(qry, struct{}{}, map[string]interface{}{"name": name})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := &Batch{Batch: &gocql.Batch{Type: gocql.LoggedBatch}}
			if err := test.bind(b, qry); err != nil {
				t.Fatal(err)
			}
			u, ok := b.Entries[0].Args[0].(gocql.UDTMarshaler)
			if !ok {
				t.Fatalf("argument is %T, expected a UDTMarshaler", b.Entries[0].Args[0])
			}
			data, err := u.MarshalUDT("first_name", textTyp)
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != "Ann" {
				t.Errorf("first_name = %q, expected Ann", data)
			}
		})
	}

	t.Run("strict", func(t *testing.T) {
		b := &Batch{Batch: &gocql.Batch{Type: gocql.LoggedBatch}}
		if err := b.Bind(Query(&gocql.Query{}, []string{"name"}).Strict(), name); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Entries[0].Args[0].(gocql.UDTMarshaler).MarshalUDT("last_name", textTyp); err == nil {
			t.Error("expected an error for a field missing in the struct")
		}
	})

	t.Run("arguments of the caller are kept", func(t *testing.T) {
		b := &Batch{Batch: &gocql.Batch{Type: gocql.LoggedBatch}}
		args := []interface{}{name}
		if err := b.Bind(qry, args...); err != nil {
			t.Fatal(err)
		}
		if _, ok := args[0].(fullName); !ok {
			t.Errorf("args[0] is %T, expected fullName", args[0])
		}
	})
}
