# Execute entity operations

`SingleEntityAccess` adds the execution and read convenience API on top of the
`SingleEntityBatch` generator. The caller supplies a `gocqlx.Session` and a context
for each operation. It does not create or close sessions, import sample
configuration, or choose a cluster or keyspace. The supplied session's mapper and
query policies apply to both binding and scanning.

For an entity represented by `people` and `people_by_age`, configure the base table
first and map the same entity to each batch prefix:

```go
type Person struct {
    ID int `db:"id"`
    Name string
    Age int
}
type rows struct {
    People *Person `db:"people"`
    PeopleByAge *Person `db:"people_by_age"`
}
type replacement struct {
    PeopleOld *Person `db:"people_old"`
    PeopleByAgeOld *Person `db:"people_by_age_old"`
    PeopleNew *Person `db:"people_new"`
    PeopleByAgeNew *Person `db:"people_by_age_new"`
}

access, err := entitybatch.NewSingleEntityAccess(session, []table.Metadata{
    {Name: "people", Columns: []string{"id", "name", "age"},
        PartKey: []string{"id"}},
    {Name: "people_by_age", Columns: []string{"id", "name", "age"},
        PartKey: []string{"age"}, SortKey: []string{"id"}},
}, entitybatch.Callbacks{
    Entity: func() interface{} { return &Person{} },
    Entities: func() interface{} { return &[]Person{} },
    Batch: func(values ...interface{}) interface{} {
        p := values[0].(*Person)
        return rows{p, p}
    },
    Replacement: func(oldValue, newValue interface{}) interface{} {
        old, current := oldValue.(*Person), newValue.(*Person)
        return replacement{old, old, current, current}
    },
})
if err != nil {
    return err
}
p := &Person{ID: 1, Name: "Alice", Age: 30}
if err := access.Create(ctx, p); err != nil {
    return err
}
p.Age = 31
if err := access.UpdateKeys(ctx, p); err != nil {
    return err
}
```

Batch callbacks can instead return `map[string]interface{}` with complete names,
for example `"people.id"`. Struct callbacks use the supplied mapper's tags, including
nested row fields. Result callbacks must return nonnil pointers to a struct and a
slice respectively; invalid top-level bindings and nil intermediate row pointers
return errors. Callbacks own application type checks and must support the inputs
passed by the caller. For concurrent use they must allocate independent results or
otherwise synchronize their own state.

`Read(ctx, keys)` gets one base-table row using its complete primary key and
returns the pointer allocated by `Entity`. Missing rows preserve
`errors.Is(err, gocql.ErrNotFound)`. `FindByPartKey` matches all partition columns;
`FindByPartKeyAndSortKey` also matches a count of leading clustering columns, from
zero through all clustering columns. An empty table name selects the base table.
Both return the slice pointer allocated by `Entities`. `SelectAll` scans the base
table into that slice; for large datasets use a bounded query or a streaming
`Queryx` iterator directly. `ExecuteStatement` provides context-aware unbound CQL
execution, for example for application-owned schema setup.

Ordinary `Update` preserves all columns that are keys in any of the entity's
tables. It requires the current keys; passing changed lookup keys can create
inconsistent view rows. `UpdateKeys` is the one-call replacement operation: it
reads the old entity by the new entity's **unchanged base key**, then deletes old
rows and inserts new rows in a batch. A failed read does not invoke the replacement
callback or write anything. To change the base key too, obtain the old entity
explicitly and call `Replace(ctx, old, current)`.

Replacement uses the shared generator's ordered microsecond timestamps. The read
is outside the mutation batch, and neither `UpdateKeys` nor `Replace` provides
read-modify-write isolation. Applications must coordinate concurrent writers and
external timestamp policies where required. Context cancellation applies to the
read and mutation queries; cancellation after a mutation has been sent does not
imply it was rolled back.

For **independent entities** in different tables, use
`NewBatchAccess(session, metadata, generateBatch)` and pass the distinct entities
to `Create`, `Update`, and `Delete`. The callback assigns each entity to its table
prefix. In this mode `Update` excludes only each table's own keys: a column that
is a key in one table may still be updated in a different table. `Tables()` returns
independent copies for application-specific reads. Tables with no mutable columns
are skipped; if none have mutable columns, `Update` returns an error.

These access objects retain the generator's textual `qb.BatchBuilder` execution
model and its [documented limitations](README.md). They add no automatic retries
or transactions beyond the supplied driver session's behavior. Explicit
`table.Metadata` describes columns and keys; application field mapping remains
with the existing `gocqlx`/`reflectx` mapper rather than a separate sample-specific
reflection convention.
