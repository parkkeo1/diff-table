# Terms and concepts

The chapters in this part define the words that diff-table uses. The rest of the book, the API, and the names in the code use each word with the meaning here. We define each term in bold where it first appears.

- [Changes and time](./changes-and-time.md) explains diffs, ticks, and progress: how diff-table describes a change, and when a change is complete.
- [Nodes and the graph](./nodes.md) explains source nodes, view nodes, arrangements, and the catalog.
- [Plans, parameters, and pages](./plans.md) explains how you describe a view, and how one view serves many viewers.
- [Roles and clusters](./roles.md) explains the coordinator, worker groups, view servers, and generations.
- [Sessions and viewports](./sessions.md) explains how clients get rows, from a subscription to the screen.

diff-table uses many terms from timely and differential dataflow, such as worker, arrangement, and frontier. When we use one of them, it has the same meaning as there.
