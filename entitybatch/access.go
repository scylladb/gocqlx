// Copyright (C) 2026 ScyllaDB
// Use of this source code is governed by a ALv2-style
// license that can be found in the LICENSE file.

package entitybatch

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/qb"
	"github.com/scylladb/gocqlx/v3/table"
)

// GenerateBatch maps application entities to a struct with table-prefixed fields,
// or a map with complete binding names such as people.id. It must return a fresh
// value, or otherwise be safe for the caller's concurrent use.
type GenerateBatch func(entities ...interface{}) interface{}

// Callbacks allocate read results and adapt application entities to batch bindings.
// Entity returns a nonnil pointer to a struct; Entities returns a nonnil pointer
// to a slice. Batch binds table.column; Replacement binds table_old.column and
// table_new.column. Callbacks must be safe for the caller's concurrent use.
type Callbacks struct {
	Entity      func() interface{}
	Entities    func() interface{}
	Batch       GenerateBatch
	Replacement func(oldEntity, newEntity interface{}) interface{}
}

// BatchAccess executes mutations of independent entities in several tables.
// The caller owns the session, its mapper and policies, and its lifetime.
// Unlike SingleEntityAccess, Update excludes only each table's own primary keys.
type BatchAccess struct {
	batch         *SingleEntityBatch
	session       gocqlx.Session
	generateBatch GenerateBatch
	update        Operation
}

// NewBatchAccess validates metadata and a caller-owned session, then prepares
// mutations. The callback maps entities to the table-prefixed binding values.
func NewBatchAccess(session gocqlx.Session, metadata []table.Metadata, generateBatch GenerateBatch) (*BatchAccess, error) {
	if session.Session == nil || generateBatch == nil {
		return nil, fmt.Errorf("entitybatch: a session and batch callback are required")
	}
	batch, err := New(metadata...)
	if err != nil {
		return nil, err
	}
	if session.Mapper == nil {
		session.Mapper = gocqlx.DefaultMapper
	}
	a := &BatchAccess{batch: batch, session: session, generateBatch: generateBatch}
	// Independent entities may use a column as a key in one table and as a
	// mutable value in another. This differs from the shared entity generator.
	//nolint:staticcheck // Preserve the generator's CQL batch and named-binding interface.
	update := qb.Batch()
	for _, t := range batch.Tables() {
		m := t.Metadata()
		keys := make(map[string]bool, len(m.PartKey)+len(m.SortKey))
		for _, k := range m.PartKey {
			keys[k] = true
		}
		for _, k := range m.SortKey {
			keys[k] = true
		}
		var columns []string
		for _, c := range m.Columns {
			if !keys[c] {
				columns = append(columns, c)
			}
		}
		if len(columns) != 0 {
			update.AddWithPrefix(t.Name(), t.UpdateBuilder(columns...))
		}
	}
	if stmt, names := update.ToCql(); len(names) != 0 {
		a.update = Operation{stmt, names}
	}
	return a, nil
}

// Tables returns independent copies of the configured tables.
func (a *BatchAccess) Tables() []*table.Table { return a.batch.Tables() }

// Create inserts the callback's entity representations into all configured tables.
func (a *BatchAccess) Create(ctx context.Context, entities ...interface{}) error {
	return a.exec(ctx, a.batch.PrebuiltOperations[Create], a.generateBatch(entities...))
}

// Update changes non-key columns using the existing primary-key values. It must
// not be used with changed key values; it does not fetch the previous entities.
func (a *BatchAccess) Update(ctx context.Context, entities ...interface{}) error {
	if a.update.Stmt == "" {
		return fmt.Errorf("entitybatch: no mutable columns")
	}
	return a.exec(ctx, a.update, a.generateBatch(entities...))
}

// Delete removes the callback's entity representations by their complete keys.
func (a *BatchAccess) Delete(ctx context.Context, entities ...interface{}) error {
	return a.exec(ctx, a.batch.PrebuiltOperations[Delete], a.generateBatch(entities...))
}

// ExecuteStatement executes an unbound CQL statement with the caller's context.
func (a *BatchAccess) ExecuteStatement(ctx context.Context, stmt string) error {
	if ctx == nil || strings.TrimSpace(stmt) == "" {
		return fmt.Errorf("entitybatch: a context and statement are required")
	}
	return a.session.ContextQuery(ctx, stmt, nil).ExecRelease()
}

func (a *BatchAccess) query(ctx context.Context, op Operation, arg interface{}) (*gocqlx.Queryx, error) {
	if ctx == nil {
		return nil, fmt.Errorf("entitybatch: a context is required")
	}
	v := reflect.ValueOf(arg)
	for v.IsValid() && v.Kind() == reflect.Ptr && !v.IsNil() {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Struct {
		if values, ok := arg.(map[string]interface{}); ok && values != nil {
			return a.session.ContextQuery(ctx, op.Stmt, op.Names).BindMap(values), nil
		}
		return nil, fmt.Errorf("entitybatch: bindings must be a nonnil struct or map[string]interface{}")
	}
	// A callback may leave a nested row pointer nil. Queryx's read-only field
	// traversal expects these intermediate pointers to be present.
	if err := a.session.Mapper.TraversalsByNameFunc(v.Type(), op.Names, func(_ int, indexes []int) error {
		field := v
		for _, index := range indexes {
			for field.Kind() == reflect.Ptr {
				if field.IsNil() {
					return fmt.Errorf("entitybatch: nil intermediate binding pointer")
				}
				field = field.Elem()
			}
			field = field.Field(index)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return a.session.ContextQuery(ctx, op.Stmt, op.Names).BindStruct(arg), nil
}

func (a *BatchAccess) exec(ctx context.Context, op Operation, arg interface{}) error {
	q, err := a.query(ctx, op, arg)
	if err != nil {
		return err
	}
	if err := q.ExecRelease(); err != nil {
		return fmt.Errorf("entitybatch: execute mutation: %w", err)
	}
	return nil
}

// SingleEntityAccess adds reads and key-changing updates for one logical entity
// stored in several tables. The first table is the base table used by Read.
// Neither the access object nor its read-modify-write convenience method provides
// isolation from other writers. Do not change its configuration after construction.
type SingleEntityAccess struct {
	*BatchAccess
	callbacks Callbacks
}

// NewSingleEntityAccess prepares access to an entity's base and lookup tables.
// All callbacks are required. The caller supplies and closes the session.
func NewSingleEntityAccess(session gocqlx.Session, metadata []table.Metadata, callbacks Callbacks) (*SingleEntityAccess, error) {
	if callbacks.Entity == nil || callbacks.Entities == nil || callbacks.Replacement == nil {
		return nil, fmt.Errorf("entitybatch: entity, entities and replacement callbacks are required")
	}
	a, err := NewBatchAccess(session, metadata, callbacks.Batch)
	if err != nil {
		return nil, err
	}
	// A logical entity's keys in any view must be preserved by ordinary Update.
	a.update = a.batch.PrebuiltOperations[Update]
	return &SingleEntityAccess{BatchAccess: a, callbacks: callbacks}, nil
}

func resultPointer(value interface{}, kind reflect.Kind) error {
	v := reflect.ValueOf(value)
	if !v.IsValid() || v.Kind() != reflect.Ptr || v.IsNil() || v.Elem().Kind() != kind {
		return fmt.Errorf("entitybatch: result callback must return a nonnil pointer to %s", kind)
	}
	return nil
}

// Read fetches a base-table row by its full primary key. The input binds
// unprefixed names. A missing row returns a nil result and gocql.ErrNotFound.
func (a *SingleEntityAccess) Read(ctx context.Context, entity interface{}) (interface{}, error) {
	result := a.callbacks.Entity()
	if err := resultPointer(result, reflect.Struct); err != nil {
		return nil, err
	}
	q, err := a.query(ctx, a.batch.PrebuiltOperations[Read], entity)
	if err != nil {
		return nil, err
	}
	if err := q.GetRelease(result); err != nil {
		return nil, fmt.Errorf("entitybatch: read: %w", err)
	}
	return result, nil
}

// FindByPartKey selects rows by every partition-key column. An empty table name
// selects the base table. Bindings are unprefixed; the result is the slice pointer
// returned by Entities, including an empty slice when no rows match.
func (a *SingleEntityAccess) FindByPartKey(ctx context.Context, tableName string, entity interface{}) (interface{}, error) {
	return a.find(ctx, GenerateFindByPartKeyOperationName(a.tableName(tableName)), entity)
}

// FindByPartKeyAndSortKey additionally matches count leading clustering columns,
// including zero or all of them. Invalid table names or counts return an error.
func (a *SingleEntityAccess) FindByPartKeyAndSortKey(ctx context.Context, tableName string, count int, entity interface{}) (interface{}, error) {
	return a.find(ctx, GenerateFindByPartKeysAndSortKeysOperationName(a.tableName(tableName), count), entity)
}

func (a *SingleEntityAccess) tableName(name string) string {
	if name == "" {
		return a.batch.Tables()[0].Name()
	}
	return name
}

func (a *SingleEntityAccess) find(ctx context.Context, name string, arg interface{}) (interface{}, error) {
	op, ok := a.batch.PrebuiltOperations[name]
	if !ok {
		return nil, fmt.Errorf("entitybatch: unsupported lookup %q", name)
	}
	return a.selectRows(ctx, op, arg)
}

func (a *SingleEntityAccess) selectRows(ctx context.Context, op Operation, arg interface{}) (interface{}, error) {
	result := a.callbacks.Entities()
	if err := resultPointer(result, reflect.Slice); err != nil {
		return nil, err
	}
	q, err := a.query(ctx, op, arg)
	if err != nil {
		return nil, err
	}
	if err := q.SelectRelease(result); err != nil {
		return nil, fmt.Errorf("entitybatch: select: %w", err)
	}
	return result, nil
}

// SelectAll selects all rows from the base table. Callers should use a bounded
// application query or streaming Queryx iterator instead for large datasets.
func (a *SingleEntityAccess) SelectAll(ctx context.Context) (interface{}, error) {
	t := a.batch.Tables()[0]
	stmt, names := t.SelectAll()
	return a.selectRows(ctx, Operation{stmt, names}, struct{}{})
}

// Replace batches deletion of old representations and insertion of new ones,
// using the shared generator's ordered timestamp pair and Replacement callback.
// It can change base keys when both old and new values are already available.
func (a *SingleEntityAccess) Replace(ctx context.Context, oldEntity, newEntity interface{}) error {
	return a.exec(ctx, a.batch.GenerateDeleteAndCreateOperation(), a.callbacks.Replacement(oldEntity, newEntity))
}

// UpdateKeys reads the old entity by the new entity's base primary key, then
// replaces its old and new representations in one mutation batch. Base primary
// keys must remain unchanged; use Replace with explicit old values otherwise.
// The read is not transactional with the batch. Callers must coordinate writers
// and external timestamps if their application needs stronger guarantees.
func (a *SingleEntityAccess) UpdateKeys(ctx context.Context, entity interface{}) error {
	old, err := a.Read(ctx, entity)
	if err != nil {
		return err
	}
	return a.Replace(ctx, old, entity)
}
