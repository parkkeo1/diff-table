# The Data Model

Everything in diff-table is a table, and everything that happens to a table is a change to some of its rows. In this chapter, we'll look at how diff-table holds that data: tables and keys, the kinds of change, the types a column can have, and how rows are laid out in memory.

## Tables, Keys, and Rows

A _table_ is a set of rows that all have the same columns, and every row has a _key_ that no other row in the table shares. Where the key comes from depends on the table. In a source table, it comes from the data itself, such as an order ID. In a view, the plan decides it: a grouped view is keyed by its group keys, for example, and a page is keyed by its sort key.

## Changes

Tables change through diffs. A _diff_ adds one row to a table, or removes one row, at a particular time. There's no separate "update" operation. When the row for a key changes, diff-table removes the old row and adds the new one in the same tick. That might seem roundabout at first, but it keeps the model small: every change is just a list of additions and removals. Because the diffs of a tick add up, their order inside the tick doesn't matter. We'll look at diffs more closely in [Changes and Time](../concepts/changes-and-time.md).

## Column Types

Every column has a type, and the type names follow Polars:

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

The first version can store lists and maps and send them to clients, but it can't do much else with them yet. That's a limit of our operators, not of the engine underneath. Timely and differential dataflow don't restrict the types of data they carry, so there's room to grow here. A list could become rows of its own, for instance, or a group could collect its values into a list.

## Strings and Dictionaries

A lot of string columns hold only a handful of distinct values, like a category or a region. Storing the same few strings in millions of rows would waste a lot of memory, so diff-table keeps the values of such a column in a _dictionary_, and each row holds a small integer ID in place of the text. Dictionaries only ever grow, and an ID never changes while the cluster runs. What's more, every process in a cluster gives the same ID to the same string, which means a group or a join on a string column works the same way on every worker.

A string column with many distinct values, such as a record ID or a free-form note, wouldn't gain anything from a dictionary. Its text is stored in the row.

## The Row Format

Inside diff-table, keys and rows are bytes in its own _row format_, which is designed to be compact and quick to read. Here's what each kind of value takes up:

- A float takes 8 bytes.
- An integer, a date, a time, or the index of an enum symbol takes a variable-length integer, so small values take less space.
- A dictionary string takes its ID, also as a variable-length integer. Any other string takes its length and then its bytes.
- A list or a map takes a count, a bitmap of its nulls, and then its elements. Lists and maps can hold other lists and maps.

Every row starts with a bitmap that has one bit per column, so a null costs a single bit and no value at all. You might expect a row to store where each column starts, but that would add 4 bytes per column to every row. Instead, a row with more than 32 columns stores where each block of 32 columns starts. A reader jumps to the right block and then walks past at most 31 values to find the column it wants.

## Partitions and Workers

In a cluster, every table is divided by key, and each worker holds a share of it. Sources split their records into _partitions_, and each worker reads its share of those. All the records for one key reach the same worker, and they arrive in order.

You won't see these shares when you use diff-table. A view reads and combines all the shares of a table, so a total across all categories, or a top 10 across categories, works just as you'd expect.
