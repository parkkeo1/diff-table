# The Data Model

Everything in diff-table is a table, and every change to a table is a change to some of its rows. In this chapter, we'll look at tables and keys, strings, and how tables are split across workers. For column types and the byte layout of rows, see [Types and Rows](../reference/types.md).

## Tables and Keys

In diff-table, a table holds rows with the same columns, and every row has a _key_ that no other row in the table shares. In a source, the key comes from the data, such as an order ID, while in a view the plan decides it (see [Views](../guide/views.md#keys)).

Keys matter because tables change through diffs, which add or remove one row (see [Changes and Time](./changes-and-time.md)). Changing the row for a key is a removal and an addition in the same tick, and the key is how a reader knows the two belong together.

## Strings and Dictionaries

Many string columns hold only a handful of distinct values, like a symbol or a category. Storing the same few strings in millions of rows wastes memory, so such a column can keep its values in a _dictionary_, and each row holds a small integer ID instead.

Dictionaries only grow, and an ID never changes while the cluster runs. Every process in a cluster also gives the same ID to the same string, because a group or a join compares IDs, and two workers that disagreed would put the same symbol in different groups. To make that work, we have one place hand out the IDs: the coordinator, which acts as the _dictionary authority_. Each worker group asks it about any string or ID it hasn't seen and caches the answer, so it asks about each one only once.

A string column with many distinct values, such as an ID or a free-form note, gains nothing from a dictionary, so its text is stored in the row.

## Partitions and Workers

Tables are divided by key, and each worker holds a share. Sources split their records into _partitions_, and each worker reads its share of them, with all the records for one key reaching the same worker in order.

These shares don't show up in the API.

A view reads and combines every share of its inputs, so a total or a top 10 across all symbols covers the rows on every worker.
