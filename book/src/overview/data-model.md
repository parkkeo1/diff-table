# The data model

This chapter describes how diff-table holds data: tables, keys, rows, column types, and changes.

## Tables, keys, and rows

A **table** is a set of rows with the same columns. Each row has a **key**, and a key is unique in its table. For a source table, the key comes from the data, such as an order ID. For a view, the key comes from the plan. For example, the key of a grouped view is its group keys, and the key of a page is its sort key.

## Changes

Tables change through diffs. A **diff** adds one row to a table, or removes one row, at a given time. To update the row of a key, diff-table removes the old row and adds the new row in the same tick. So every change is a list of additions and removals. The diffs of one tick sum, so their order inside the tick does not matter. [Changes and time](../concepts/changes-and-time.md) explains diffs in more detail.

## Column types

Each column has a type. The names of the types follow Polars:

| Type | Values |
|---|---|
| `Boolean` | True or false |
| `Int32`, `Int64` | Signed integers |
| `Float32`, `Float64` | Floating-point numbers |
| `String` | UTF-8 text |
| `Enum` | Text from a fixed list of values, sorted in the order of the list |
| `Date` | Days since 1970-01-01 |
| `Time` | The time after midnight, in milliseconds, microseconds, or nanoseconds |
| `Datetime` | The time since the Unix epoch, in one of those units, with an optional time zone |
| `List` | A list of values of one type |
| `Map` | Text keys, each with a value of one type |

Any column can hold nulls.

The first version stores lists and maps, and sends them to clients, but it has few operations on them. Timely and differential dataflow put no limit on the types of data, so we can add operations later. A list could become rows of its own, or a group could collect its values into a list.

## Strings and dictionaries

Many string columns hold only a few distinct values, such as a category or a region. diff-table stores the values of such a column in a **dictionary**, and each row holds a small integer ID in place of the text. A dictionary only grows, and an ID never changes while the cluster runs. Every process of a cluster gives the same ID to the same string. So a group or a join on a string column works the same on every worker.

A string column with many distinct values, such as a record ID or a note, stores its text in the row.

## The row format

diff-table stores keys and rows as bytes in its own **row format**. A float takes 8 bytes. An integer, a date, a time, or the index of an enum symbol takes a variable-length integer, so small values take less space. A dictionary string takes its ID as a variable-length integer, and other strings take a length and their bytes. A list or a map takes a count, a bitmap of its nulls, and its elements. Lists and maps can hold other lists and maps.

Each row starts with a bitmap that has one bit for each column, so a null costs one bit and no value. A row does not store an offset for each column. A row of more than 32 columns stores the offset of each block of 32 columns. So a reader finds any column after at most 31 values.

## Partitions and workers

Each worker of a cluster holds a share of each table, by key. A source divides its records into **partitions**, and each worker reads its share of the partitions. All the records of one key reach the same worker, in order.

Users do not see these shares. A view reads and combines all the shares of a table. So a total over all categories, or a top 10 across categories, works as you expect.
