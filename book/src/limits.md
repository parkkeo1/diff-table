# Known limits

This chapter lists what the first version of diff-table does not do, and what we plan to do about each limit.

## Faults

- **The coordinator is a single point of failure.** Each cluster has one coordinator. While it is down, the cluster cannot add views or start sessions, and worker groups cannot add new strings to dictionaries.
- **A lost worker group restarts the cluster.** A timely computation cannot lose a worker, so a lost worker group ends the generation. The next generation reads all its rows again from its sources, and every client gets new snapshots. To tolerate lost workers later, we can run replica clusters that read the same sources, so that a view server moves to a healthy replica. Sources that can replay their data also make a new generation faster. A feed cannot replay, so a new generation sees only the records that come after it starts.

## Performance

- **A slow view slows the other views on the same workers.** A tick waits for every view. The cost measures of each view help you find a slow view and remove it. You can also put heavy views in a cluster of their own. We plan real isolation for a later version.
- **New strings wait for the coordinator.** A worker group asks the coordinator for each string that it has not seen. This happens mostly while a table loads. Later, the dictionary authority can move to a process of its own, which scales on its own.

## Features

- **Upsert sources only.** Append-only sources, with a retention policy, come later.
- **Lookup joins only.** General joins come later.
- **Few operations on lists and maps.** You can store lists and maps and show them, but not compute with them yet.
- **No quotas or admission control.** One expensive view can use too much memory, and diff-table does not stop it.
- **A Rust client only.** The protocol works with any language, but the first version has a client library in Rust alone.

## Security

- **No authentication.** The client API accepts every client. An application can add its own checks as middleware of axum and tower.
- **Session IDs are not secrets.** A view server numbers its sessions in order, and a unary call names its session by that number. So a client can send requests for the session of another client.
- **No TLS by default in the Rust client.** `connect` uses plain HTTP. To use TLS, give `connect_with` an HTTP client that has TLS, or put a proxy in front of the view server.
- **No encryption between processes.** The links between the processes of a cluster, and the timely connections between worker groups, use plain TCP. Run a cluster on a private network.
