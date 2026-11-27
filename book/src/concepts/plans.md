# Plans, parameters, and pages

This chapter explains how you describe a view, and how one view serves many viewers who each choose their own values.

## Plans

A **plan** describes a view. It names its input nodes, lists the operations to apply, and declares its parameters. In Rust, you build a plan with functions in the style of Polars, such as `col`, `lit`, and `filter`. Clients in other languages build the same plan as protobuf messages.

When a plan arrives, the coordinator checks it against the catalog. It checks that each input exists, that each column exists, and that each expression has a valid type. Then it compiles the plan into differential dataflow operators on every worker.

A **lookup join** matches each row of a table with at most one row of a second table. It finds the row whose key equals the value of a column in the first table. The output has the same key and the same number of rows as the first table. A left join keeps the rows that have no match, with nulls in the columns of the second table. General joins come in a later version.

## Parameters and bindings

A **parameter** is a named value in a plan that each viewer chooses, such as a filter value or a page offset. Each parameter has a type and a default value.

A **binding** is one set of values for the parameters of a node. A node computes its rows once for each binding, and all its bindings run in one dataflow. All the bindings share the rows of the input. Each binding reads them from the shared arrangement, and it keeps no copy of them. Viewers who choose the same values share one binding.

## Pages

A **page** is a range of rows from a sorted table, such as the newest 500 events. Each row of a page uses its sort key as its key. So when a new row reaches the top of the page, the page changes by one addition and one removal. It does not send a new list of rows.

A page works in two stages. Each worker keeps the top rows of the rows that it holds. Then one worker merges those rows into the page. Different views merge their pages on different workers, so the work spreads across the cluster.
