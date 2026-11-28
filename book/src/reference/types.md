# Types and Rows

This page lists the column types and the byte layout of rows. For how expressions produce nulls, see [Views](../guide/views.md#nulls).

## Column Types

Type names follow Polars. Any column can hold nulls.

| Type | Values |
|---|---|
| `Boolean` | True or false |
| `Int32`, `Int64` | Signed integers |
| `Float32`, `Float64` | Floating-point numbers |
| `String` | UTF-8 text |
| `Enum` | Text from a fixed list of values, sorted in the order of the list |
| `Date` | Days since 1970-01-01 |
| `Time` | Time after midnight, in milliseconds, microseconds, or nanoseconds |
| `Datetime` | Time since the Unix epoch, in one of those units, with an optional time zone |
| `List` | A list of values of one type |
| `Map` | Text keys, each with a value of one type |

Lists and maps can be stored and sent to clients, but plans can't compute with them yet. That's a limit of our operators, not of timely or differential dataflow, which can carry any type.

## The Row Format

Inside diff-table, keys and rows are bytes in a compact _row format_. Each value takes:

| Value | Bytes |
|---|---|
| Float | 8 |
| Integer, date, time, or enum index | A variable-length integer, so small values are short |
| Dictionary string | Its ID, as a variable-length integer |
| Other string | Its length, then its bytes |
| List or map | A count, a bitmap of its nulls, then its elements (which can be lists or maps) |

Every row starts with a bitmap with one bit per column, so a null costs one bit and no value.

A row doesn't store where each column starts, since that would add 4 bytes per column to every row. Instead, a row with more than 32 columns stores where each block of 32 columns starts. A reader jumps to the right block and then walks past at most 31 values.

`RowWriter` writes rows and `Layout` reads them, both in `diff_table::data`.
