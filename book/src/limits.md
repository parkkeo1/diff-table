# Known Limits

No first version does everything, and we'd rather you hear about the gaps from us than find them in production. Here's what the first version of diff-table doesn't do yet, and what we plan to do about each gap.

## Faults

**The coordinator is a single point of failure.** Each cluster has exactly one coordinator. While it's down, the cluster can't add views or start sessions, and worker groups can't add new strings to their dictionaries.

**Losing a worker group restarts the cluster.** As we saw in [Roles and Clusters](./concepts/roles.md), a timely computation can't lose a worker, so a lost worker group ends the generation. The next generation reads all of its rows from its sources again, and every client gets fresh snapshots. Later on, we could tolerate lost workers by running replica clusters that read the same sources, so a view server could move over to a healthy replica. Sources that can replay their data would also help a new generation get going faster. A feed can't replay, so a new generation only sees the records that arrive after it starts.

## Performance

**A slow view slows down the other views on the same workers.** A tick waits for every view, so one expensive view holds up its neighbors. The cost measures for each view help you find the slow one and remove it, and you can also give heavy views a cluster of their own. We plan real isolation for a later version.

**New strings wait for the coordinator.** A worker group asks the coordinator about every string it hasn't seen before. This mostly happens while a table is loading. Later, the dictionary authority could move into its own process, where it could scale independently.

## Features

There are also features we haven't built yet:

- Sources are upsert sources only. Append-only sources, with a retention policy, will come later.
- Joins are lookup joins only. General joins will come later.
- You can store lists and maps and show them, but you can't compute with them yet.
- There are no quotas and no admission control, so one expensive view can use too much memory without anything stopping it.
- The protocol works with any language, but the only client library so far is the Rust one.

## Security

**There's no authentication.** The client API accepts every client. If you need checks, your application can add them as axum or tower middleware.

**Session IDs aren't secrets.** A view server numbers its sessions in order, and a unary call names its session by that number. That means a client could send requests for someone else's session, which is one more reason to put your own authentication in front.

**The Rust client doesn't use TLS by default.** `connect` uses plain HTTP. To use TLS, pass `connect_with` an HTTP client that has TLS set up, or put a proxy in front of the view server.

**Nothing is encrypted between processes.** The links between a cluster's processes, and the timely connections between worker groups, all use plain TCP. Run your cluster on a private network.
