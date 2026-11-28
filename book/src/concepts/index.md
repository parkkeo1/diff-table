# Terms and Concepts

Every system has its own vocabulary, and diff-table is no exception. The chapters in this part introduce the words we'll use for the rest of the book. The API and the code use the same words with the same meanings, so once you know them, the rustdoc should feel familiar too. When a term first appears, it's in italics.

Here's what this part covers:

- [Changes and Time](./changes-and-time.md) explains diffs, ticks, and progress: how diff-table describes a change, and how a reader knows a change is complete.
- [Nodes and the Graph](./nodes.md) explains source nodes, view nodes, arrangements, and the catalog.
- [Plans, Parameters, and Pages](./plans.md) explains how you describe a view, and how one view can serve many viewers.
- [Roles and Clusters](./roles.md) explains the coordinator, worker groups, view servers, and generations.
- [Sessions and Viewports](./sessions.md) follows rows from a subscription all the way to a client's screen.

We borrow a lot of terms from timely and differential dataflow, such as *worker*, *arrangement*, and *frontier*. When we use one of them, it means the same thing it means there.
