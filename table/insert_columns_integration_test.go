// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

//go:build all || integration
// +build all integration

package table_test

import (
	"context"
	"errors"
	"testing"

	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/gocqlxtest"
	"github.com/scylladb/gocqlx/v3/qb"
	"github.com/scylladb/gocqlx/v3/table"
)

func TestInsertColumnsQueryIntegration(t *testing.T) {
	session := gocqlxtest.CreateSession(t)
	defer session.Close()

	const name = "table_insert_columns"
	if err := session.ExecStmt(`CREATE TABLE ` + name + ` (id int PRIMARY KEY, kept text, changed text)`); err != nil {
		t.Fatal(err)
	}
	tbl := table.New(table.Metadata{
		Name:    name,
		Columns: []string{"id", "kept", "changed"},
		PartKey: []string{"id"},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tests := []struct {
		name  string
		query func() *gocqlx.Queryx
	}{
		{
			name: "query",
			query: func() *gocqlx.Queryx {
				return tbl.InsertColumnsQuery(session, "changed", "id")
			},
		},
		{
			name: "context query",
			query: func() *gocqlx.Queryx {
				q := tbl.InsertColumnsQueryContext(ctx, session, "changed", "id")
				if q.Context() != ctx {
					t.Error("insert query did not retain the supplied context")
				}
				return q
			},
		},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := tbl.InsertQuery(session).BindMap(qb.M{
				"id": i, "kept": "preserved", "changed": "before",
			}).ExecRelease(); err != nil {
				t.Fatal("insert complete row:", err)
			}
			// The bound struct has no field for the omitted column. Including all
			// metadata columns would fail binding or overwrite the existing value.
			if err := test.query().BindStruct(struct {
				ID      int
				Changed string
			}{ID: i, Changed: "after"}).ExecRelease(); err != nil {
				t.Fatal("insert selected columns:", err)
			}
			var got struct {
				Kept    string
				Changed string
			}
			if err := tbl.GetQuery(session, "kept", "changed").BindMap(qb.M{"id": i}).GetRelease(&got); err != nil {
				t.Fatal("read row:", err)
			}
			if got.Kept != "preserved" || got.Changed != "after" {
				t.Fatalf("row = %+v, want kept=preserved and changed=after", got)
			}
		})
	}

	cancel()
	err := tbl.InsertColumnsQueryContext(ctx, session, "id").BindMap(qb.M{"id": 10}).ExecRelease()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled insert error = %v, want context.Canceled", err)
	}
}
