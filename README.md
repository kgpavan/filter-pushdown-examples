# filter-pushdown-examples

This project contains some examples of Spark DataFrames with filters that are pushed down to the data source.
Additionally, examples.MyBaseRelation is a basic implementation of a custom BaseRelation from which a DataFrame can be
created.

## Running the examples

The demo is an executable Scala application:

```bash
gradle run
```

It prints both results and physical plans for:

- equality and numeric predicates
- inferred and explicit CSV schemas
- custom `BaseRelation` filter pushdown
- column projection with filtering
- nested `AND`, `OR`, and `NOT` predicates
- joins between a custom relation and an in-memory DataFrame
- filtering before and after aggregation

The custom relation in `MyBaseRelation` implements `PrunedFilteredScan`, so Spark can pass requested columns and
supported `Filter` expressions to `buildScan`. The `Number of returned rows` line shows how many rows remain after
source-side filtering. `explain()` output is useful for confirming whether a predicate appears in a `Filter` or in the
`Scan MyBaseRelation` node.