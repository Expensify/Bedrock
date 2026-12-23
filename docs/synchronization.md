---
layout: default
---

Synchronization
====
Bedrock's primary feature is its ability to seamlessly synchronize data between multiple nodes, manage distributed commits across those nodes, and automatically failover (and recover) in response to failure.  This enables for very reliable configurations [across multiple datacenters](https://bedrockdb.com/multizone.html) (or availability zones).  A general description of how this works follows:

1. Any number of nodes starts up, each of which has a unique priority (except for "permafollowers", which have 0 priority and are invisible from a quorum perspective, but provide additional read capacity).

2. All nodes attempt to connect to all other nodes.

3. During this process all nodes `SYNCHRONIZE` from their peers, advertising their highest contiguous journal ID as `CommitCount` and the latest nonblank entry up through that commit as `HashCommitID` and `Hash`. Anybody who has newer data will respond with the missing transactions in commit ID order. The journal accepts [GUID transaction hashes and blank entries](https://bedrockdb.com/blockchain.html).

4. Nodes compare the ID and hash of the latest nonblank entry in their shared journal prefix. Trailing blank entries do not affect agreement, but are included when determining which node is ahead. Nodes that disagree disconnect from each other, excluding forked nodes from participation.

5. The Paxos distributed consensus algorithm is used to identify which of the connected nodes has the highest priority.  If enough of the *configured* nodes are online and agree, the highest node will stand up as `LEADER`.  All other nodes begin `FOLLOWING` to that leader.  (On the other hand, if too few of the configured nodes are able to connect so as to achieve quorum, then nobody will stand up, thereby avoiding the "split brain" problem.)

6. Once a node begins `LEADING` or `FOLLOWING`, it opens up its external port to begin accepting traffic from clients (typically webservers).  Clients are typically configured to connect to the "nearest" node from a latency perspective, but all nodes appear equally capable from the outside -- the client has no awareness of who is or isn't the leader.

7. Each node processes read requests from its local database.  By default it will respond based on the latest data.  However, the client can optionally provide a `commitCount`, which if larger than the current commit count of that node's database, will cause the node to hold off on responding until the database has been synchronized up to that point.  In this way, clients can avoid inconsistency by querying two different nodes with different states (though in practice, clients should attempt to query the same node repeatedly to avoid any unnecessary delay).  All of this is provided "out of the box" by Bedrock's [PHP client library](https://github.com/Expensify/Bedrock-PHP).

8. Write commands are escalated to the leader, which commits them to its own database and then streams them to the followers.  The leader does not wait for followers to acknowledge a transaction before committing it, which is what allows write throughput to exceed `1/median(rtt)` transactions per second.

   Live `TRANSACTION` messages identify the commit with `ID`. Currently, leaders also send the deprecated `NewCount` alias for older peers. Receivers use `ID` when present and otherwise fall back to `NewCount`; when both are present, `NewCount` is ignored. Once all nodes support `ID`, sending and accepting `NewCount` can be removed.

   Each replicated commit includes its commit ID, hash, SQL, and a `Snapshot` dependency ([see the hct_journal documentation](https://sqlite.org/hctree/doc/hctree/doc/hctree/replication2.md)). Experimental HC-Tree leaders always send SQLite's actual dependency. With `-parallelCommits` they broadcast live commits as workers finish them; otherwise broadcasts are in ID order. Legacy journal entries depend on `ID - 1`, which is also the fallback when `Snapshot` is absent. A conflict that consumed an ID closes its slot with a blank entry.

   Followers buffer live commits by ID and apply them serially by default. An experimental HC-Tree follower with `-parallelCommits` can apply a commit ahead of a gap once its dependency snapshot is available. The advertised commit count and hash describe only contiguous history in either mode.

   On subscription, the leader fixes the final catch-up ID at the higher of the subscriber's contiguous ID and the largest ID already broadcast. It sends history through that ID in order once the range is complete, then delivers live messages above it. While a gap is open, later broadcasts are buffered for the joining peer only; if the buffer fills or the subscription times out, the peer reconnects.

   Live transactions are accepted only from the selected leader. Any duplicate commit ID, including an ID at or below the contiguous commit count, is discarded and treated as a fork from the sender, even if its hash matches. Pending IDs stay reserved until contiguous progress covers them, including while applying or completed beyond a gap; duplicate handling does not compare GUIDs or read the journal. When abandoning a replication session, the node drains its workers and rolls the native journal back to the contiguous prefix.

   Synchronization and subscription catch-up batches are sent in commit ID order with their stored snapshot dependencies, regardless of the sender's `-parallelCommits` setting. Replay is serial by default. An experimental HC-Tree follower started with `-parallelCommits` can replay independent entries within each batch in parallel. Legacy journal entries are replayed sequentially, including the transaction at the migration boundary.

   The sync thread continues processing peer messages while workers apply one batch at a time. The response timeout ends when the response arrives. After `SUBSCRIPTION_APPROVED`, the follower queues live transactions from the selected leader, even if they arrive out of order. Once every commit through the last ID in the approval has been applied, the node enters `FOLLOWING` and releases the queued live transactions for replay.

   If the leader disconnects or steps down during replay, the follower lets workers pick up both approval and live transactions for up to ten seconds. This keeps a large approval from delaying failover indefinitely. The follower still waits for active writes to finish or roll back before returning to `SEARCHING`. It discards any remaining queued transactions and resumes synchronization from its contiguous commit count. If no other node has the discarded transactions, those writes are lost.

9. The cost of not waiting is that the leader can "race ahead" of the cluster: if it crashes with commits that haven't reached anyone else, those commits are lost.  A cluster is therefore only as durable as the leader's ability to hand its commits off before it dies.  There is no per-transaction way to ask for a stronger guarantee.

10. After a write transaction is processed, the response is returned to the node that escalated it, and then back to the client.

11. If the leader dies before an escalated command has been processed, the follower will re-escalate the command to the new leader once elected.  Furthermore, followers will continue accepting commands during the period of leader failover, thereby ensuring that the client sees no "downtime" and merely a short delay (typically imperceptible).

12. When the leader returns to operation, the leader will synchronize any transactions it missed while down, and then stand back up and take over control from the interim leader seamlessly.
