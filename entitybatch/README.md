# Entity batch operations

`entitybatch` generates operations for a logical entity stored in several tables,
such as a base table and lookup tables with different primary keys. It generates
CQL and ordered binding names; the caller owns the session and executes the query.

Create a generator once with the base table first:

```go
batch, err := entitybatch.New(
    table.Metadata{
        Name: "people", Columns: []string{"id", "name", "age"},
        PartKey: []string{"id"},
    },
    table.Metadata{
        Name: "people_by_age", Columns: []string{"id", "name", "age"},
        PartKey: []string{"age"}, SortKey: []string{"id"},
    },
)
if err != nil {
    return err
}
```

`New` validates and copies the metadata. `Tables()` returns independent copies.
Treat `PrebuiltOperations` and its slices as read-only, including during concurrent
use. The generator must not be copied after first use.

The map contains `Create`, `Read`, `Update` and `Delete` operations. Batch names
have table prefixes so that each table can bind its own row representation:

```go
type Person struct {
    ID int `db:"id"`
    Name string
    Age int
}
p := Person{ID: 1, Name: "Alice", Age: 30}
args := struct {
    People Person `db:"people"`
    PeopleByAge Person `db:"people_by_age"`
}{p, p}
op := batch.PrebuiltOperations[entitybatch.Create]
err = session.Query(op.Stmt, op.Names).BindStruct(args).ExecRelease()
```

`Read` selects by the first table's full primary key. Each table also has a
partition-key lookup, named by `GenerateFindByPartKeyOperationName(tableName)`,
and clustering-prefix lookups, named by
`GenerateFindByPartKeysAndSortKeysOperationName(tableName, count)`. The count is
the number of leading clustering columns, including zero and the full count.
These selects use unprefixed binding names.

`Update` only changes columns that are not keys in **any** configured table. Bind
the current key values. Tables with no such columns are skipped; if every table
has only key columns, the map has no `Update` entry. To change a lookup key, use
`GenerateDeleteAndCreateOperation()` and bind the previous rows under
`people_old` / `people_by_age_old` and the replacement rows under
`people_new` / `people_by_age_new`.

Delete/create statements carry two distinct microsecond timestamps. All deletes
use the earlier value and all inserts use the later one, so rows whose primary
keys did not change are still recreated. Pairs increase across calls on the same
generator, including concurrent calls and a clock that moves backwards. This
orders timestamps, not concurrent callers' application intent. It does not
coordinate with other generators or writers, and a read before generating the
batch is not part of its transaction.

Operations use the CQL `qb.BatchBuilder` representation. Its documented
single-query limitations apply, including preparing the whole batch and using a
query observer. For native batch preparation and batch observers, use
`session.Batch` with individual queries instead. This package does not make
large or cross-partition batches a throughput optimization.
