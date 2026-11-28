# Limits

This page lists what the first version of diff-table doesn't do yet, and what we plan to do about each gap. For things it doesn't try to do at all, see the [FAQ](../faq.md).

## Faults

- **The coordinator is a single point of failure.** While it's down, the cluster can't add views or start sessions, and worker groups can't add new strings to their dictionaries.
- **Losing a worker group restarts the computation.** A timely computation can't lose a worker, so the coordinator ends the generation. The next one reads its rows from its sources again, and every client gets fresh snapshots (see [Faults](../guide/faults.md#lost-worker-groups)). Later, replica clusters that read the same sources could let a view server move to a healthy replica, and sources that can replay would help a new generation start faster.

## Performance

- **A slow view slows the other views on the same workers.** A tick waits for every view. Use the [cost measures](../guide/observability.md#view-costs) to find a slow view, and remove it or give heavy views their own cluster. Real isolation is planned.
- **New strings wait for the coordinator.** A worker group asks the coordinator about every string it hasn't seen, which mostly happens while a table loads. Later, the dictionary authority could move to its own process and scale on its own.

## Features

- Sources are upsert sources only. Append-only sources, with a retention policy, are planned.
- Joins are lookup joins only. General joins are planned.
- Lists and maps can be stored and shown, but plans can't compute with them.
- There are no quotas or admission control, so one expensive view can use too much memory.
- The only client library is the Rust one. Other languages generate clients from the `.proto` files.

## Security

- **There's no authentication.** The client API accepts every client. Add your own checks as axum or tower middleware.
- **Session IDs aren't secrets.** A view server numbers its sessions in order, and a unary call names its session by number, so a client could send requests for someone else's session. That's another reason to put authentication in front.
- **The Rust client uses plain HTTP by default.** For TLS, pass an HTTP client with TLS to `connect_with`, or put a proxy in front of the view server.
- **Nothing is encrypted between processes.** Links and timely connections use plain TCP. Run the cluster on a private network.
