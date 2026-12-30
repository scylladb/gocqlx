// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

// Package entitybatch builds operations for an entity stored in several tables,
// for example a base table and manually maintained lookup tables.
package entitybatch

import (
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/scylladb/gocqlx/v3/qb"
	"github.com/scylladb/gocqlx/v3/table"
)

// Operation is a CQL statement and its ordered binding names. Use it with
// session.Query(op.Stmt, op.Names), then bind and execute through Queryx.
type Operation struct {
	Stmt  string
	Names []string
}

// Names of the common prebuilt operations.
const (
	Create = "Create"
	Read   = "Read"
	Update = "Update"
	Delete = "Delete"
)

// SingleEntityBatch generates operations over one entity's table representations.
// The first table is the base table used by Read. Batch binding names are
// prefixed by the table name, for example people.id. Read and lookup names are
// unprefixed. PrebuiltOperations is read-only after construction.
//
// Batches use qb.BatchBuilder and its single-query execution model. Its documented
// limitations also apply here. This type owns no session and performs no reads.
// Do not copy a SingleEntityBatch after first use.
type SingleEntityBatch struct {
	PrebuiltOperations map[string]Operation
	tables             []*table.Table
	lastTimestamp      atomic.Int64
}

// New validates and copies table metadata, then builds reusable operations.
// Each table must have a unique name, nonempty columns and a partition key.
// Every key column must be listed in Columns and occur only once in the key.
// Update excludes every column used as a key in any configured table. If none of
// the tables has other columns, no Update operation is produced.
func New(metadata ...table.Metadata) (*SingleEntityBatch, error) {
	if len(metadata) == 0 {
		return nil, fmt.Errorf("entitybatch: at least one table is required")
	}
	b := &SingleEntityBatch{tables: make([]*table.Table, 0, len(metadata))}
	names := make(map[string]bool, len(metadata))
	keys := make(map[string]bool)
	for _, m := range metadata {
		if names[m.Name] {
			return nil, fmt.Errorf("entitybatch: duplicate table %q", m.Name)
		}
		if err := validateMetadata(m); err != nil {
			return nil, err
		}
		names[m.Name] = true
		for _, key := range append(slices.Clone(m.PartKey), m.SortKey...) {
			keys[key] = true
		}
		b.tables = append(b.tables, table.New(cloneMetadata(m)))
	}
	b.prebuild(keys)
	return b, nil
}

func validateMetadata(m table.Metadata) error {
	if m.Name == "" || len(m.Columns) == 0 || len(m.PartKey) == 0 {
		return fmt.Errorf("entitybatch: table %q requires a name, columns and a partition key", m.Name)
	}
	columns := make(map[string]bool, len(m.Columns))
	for _, column := range m.Columns {
		if column == "" || columns[column] {
			return fmt.Errorf("entitybatch: table %q has an empty or duplicate column %q", m.Name, column)
		}
		columns[column] = true
	}
	keys := make(map[string]bool)
	for _, key := range append(slices.Clone(m.PartKey), m.SortKey...) {
		if !columns[key] || keys[key] {
			return fmt.Errorf("entitybatch: table %q has a missing or duplicate key column %q", m.Name, key)
		}
		keys[key] = true
	}
	return nil
}

func cloneMetadata(m table.Metadata) table.Metadata {
	m.Columns = slices.Clone(m.Columns)
	m.PartKey = slices.Clone(m.PartKey)
	m.SortKey = slices.Clone(m.SortKey)
	return m
}

func (b *SingleEntityBatch) prebuild(keys map[string]bool) {
	b.PrebuiltOperations = make(map[string]Operation)
	//nolint:staticcheck // This generator returns CQL and binding names, not an executable native batch.
	create, update, del := qb.Batch(), qb.Batch(), qb.Batch()
	hasUpdate := false
	for _, t := range b.tables {
		m := t.Metadata()
		create.AddWithPrefix(m.Name, t.InsertBuilder())
		del.AddWithPrefix(m.Name, t.DeleteBuilder())
		var mutable []string
		for _, column := range m.Columns {
			if !keys[column] {
				mutable = append(mutable, column)
			}
		}
		if len(mutable) != 0 {
			update.AddWithPrefix(m.Name, t.UpdateBuilder(mutable...))
			hasUpdate = true
		}
		stmt, names := t.Select(m.Columns...)
		b.PrebuiltOperations[GenerateFindByPartKeyOperationName(m.Name)] = Operation{stmt, names}
		for count := 0; count <= len(m.SortKey); count++ {
			stmt, names := qb.Select(m.Name).Columns(m.Columns...).
				Where(t.PrimaryKeyCmp()[:len(m.PartKey)+count]...).ToCql()
			b.PrebuiltOperations[GenerateFindByPartKeysAndSortKeysOperationName(m.Name, count)] = Operation{stmt, names}
		}
	}
	stmt, names := create.ToCql()
	b.PrebuiltOperations[Create] = Operation{stmt, names}
	stmt, names = del.ToCql()
	b.PrebuiltOperations[Delete] = Operation{stmt, names}
	if hasUpdate {
		stmt, names = update.ToCql()
		b.PrebuiltOperations[Update] = Operation{stmt, names}
	}
	stmt, names = b.tables[0].Get(b.tables[0].Metadata().Columns...)
	b.PrebuiltOperations[Read] = Operation{stmt, names}
}

// Tables returns independent copies of the configured tables in their original order.
func (b *SingleEntityBatch) Tables() []*table.Table {
	tables := make([]*table.Table, len(b.tables))
	for i, t := range b.tables {
		tables[i] = table.New(cloneMetadata(t.Metadata()))
	}
	return tables
}

// GenerateDeleteAndCreateOperation replaces old rows with new rows when key values
// change. Bind old values under table_old and new values under table_new.
// Deletes share one timestamp; inserts share a timestamp one microsecond later,
// so an insert wins even when the old and new primary keys are equal. Timestamp
// pairs increase across calls on this instance, including concurrent calls.
// This does not coordinate timestamps with other instances or external writers,
// or make a preceding read part of the batch transaction.
func (b *SingleEntityBatch) GenerateDeleteAndCreateOperation() Operation {
	return b.deleteAndCreateAt(time.Now())
}

func (b *SingleEntityBatch) deleteAndCreateAt(now time.Time) Operation {
	deleteTimestamp := now.UnixMicro()
	for {
		last := b.lastTimestamp.Load()
		if deleteTimestamp <= last {
			deleteTimestamp = last + 1
		}
		if b.lastTimestamp.CompareAndSwap(last, deleteTimestamp+1) {
			break
		}
	}
	//nolint:staticcheck // Preserve the same CQL and named-binding interface as the prebuilt operations.
	batch := qb.Batch()
	for _, t := range b.tables {
		batch.AddWithPrefix(t.Name()+"_old", t.DeleteBuilder().Timestamp(time.UnixMicro(deleteTimestamp)))
	}
	for _, t := range b.tables {
		batch.AddWithPrefix(t.Name()+"_new", t.InsertBuilder().Timestamp(time.UnixMicro(deleteTimestamp+1)))
	}
	stmt, names := batch.ToCql()
	return Operation{stmt, names}
}

// GenerateFindByPartKeyOperationName names the partition-key lookup for a table.
func GenerateFindByPartKeyOperationName(tableName string) string {
	return "FindByPartKey_" + tableName
}

// GenerateFindByPartKeysAndSortKeysOperationName names a lookup using all partition
// key columns and numSortCols leading clustering columns, from zero through the
// number of clustering columns in the table metadata.
func GenerateFindByPartKeysAndSortKeysOperationName(tableName string, numSortCols int) string {
	return "FindByPartKeyAndSortKey_" + tableName + "_" + strconv.Itoa(numSortCols)
}
