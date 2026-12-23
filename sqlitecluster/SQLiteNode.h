#pragma once
#include <libstuff/libstuff.h>
#include <libstuff/SSynchronizedQueue.h>
#include <libstuff/STCPManager.h>
#include <sqlitecluster/SQLite.h>
#include <sqlitecluster/SQLitePool.h>

#include <chrono>
#include <mutex>
#include <condition_variable>
#include <optional>
#include <thread>

// This file is long and complex. For each nested sub-structure (I.e., classes inside classes) we have attempted to
// arrange things as such:
// For each public/private block:
// 1. classes/structs/type definitions
// 2. static members
// 3. static methods
// 4. const methods
// 5. non-const methods
// 6. const instance members
// 7. non-const instance members.
// 8. In each of these sections, things should be alphabetized.

/*
 * Rules for maintaining SQLiteNode methods so that atomicity works as intended.
 *
 * No non-const members should be publicly exposed.
 * Any public method that is `const` must shared_lock<>(_stateMutex).
 * Alternatively, a public `const` method that is a simple getter for an atomic property can skip the lock.
 * Any public method that is non-const must unique_lock<>(_stateMutex) before changing any internal state, and must hold
 * this lock until it is done changing state to make this method's changes atomic.
 * Any private methods must not call public methods.
 * Any private methods must not lock _stateMutex (for recursion reasons).
 * Any public methods must not call other public methods.
 *
 * Replication workers protect their queue with _replicateMutex and never acquire _stateMutex. State transitions join
 * them before changing database roles, including while a synchronization batch is being applied.
 * `sendMessageToPeer` is another exception: sync-thread callbacks call it with _stateMutex already held.
 *
 */

class SQLiteCommand;
class SQLiteServer;
class SQLitePeer;

// Possible states of a node in a DB cluster
enum class SQLiteNodeState
{
    UNKNOWN,
    SEARCHING,     // Searching for peers
    SYNCHRONIZING, // Synchronizing with highest priority peer
    WAITING,       // Waiting for an opportunity to leader or follower
    STANDINGUP,    // Taking over leadership
    LEADING,       // Acting as leader node
    STANDINGDOWN,  // Giving up leader role
    SUBSCRIBING,   // Preparing to follow the leader
    FOLLOWING      // Following the leader node
};

// Distributed, leader/follower, failover, transactional DB cluster
class SQLiteNode : public STCPManager {
    // This exists to expose internal state to a test harness. It is not used otherwise.
    friend struct SQLiteNodeTest;
    friend struct SQLiteNodeJournalRollbackTest;
    friend struct SQLiteNodeBroadcastTest;
    friend struct SQLiteNodeSyncReplayTest;
    friend class SQLiteNodeTester;

public:
    using MessageHandler = function<void (const SData&)>;

    // This is a globally accessible pointer to some node instance. The intention here is to let signal handling code attempt to kill outstanding
    // peer connections on this node before shutting down. Generally, there is only a single node instance per application, and this will
    // refer to that node, there may be exceptions in cases like test harnesses.
    static SQLiteNode* KILLABLE_SQLITE_NODE;

    // If the above node has been killed, this will be set. The intention is to be able to detect and avoid various race conditions,
    // i.e., immediately reconnecting a network socket after killing it.
    static atomic<bool> NODE_KILLED;

    static const size_t PARALLEL_REPLICATION_THREADS;

    // Receive timeout for cluster messages.
    static const uint64_t RECV_TIMEOUT;

    // Get and SQLiteNode State from it's name.
    static SQLiteNodeState stateFromName(const string& name);

    // Return the string representing an SQLiteNode State
    static const string& stateName(SQLiteNodeState state);

    // Get's the commitCount from the underlying DB.
    // Does not block.
    uint64_t getCommitCount() const;

    // Get's the number of WAL frames that are currently waiting to be checkpointed.
    uint64_t getOutstandingFramesToCheckpoint() const;

    // Get's the current leader version (our own version if we're leading)
    // Can block.
    const string getLeaderVersion() const;

    // Gets a copy of the peer state as an STable.
    // Can block.
    list<STable> getPeerInfo() const;

    // Gets a random follower peer that is in the same version as leader.
    string getEligibleFollowerForForwardingAddress() const;

    // Returns our current priority.
    // Does not block.
    int getPriority() const;

    // Sets the node priority to 1 and broadcasts STATE to the cluster.
    // Can block.
    void setShutdownPriority();

    // Returns our current state.
    // Does not block.
    SQLiteNodeState getState() const;

    // Return the command address of the current leader, if there is one (empty string otherwise).
    // Can block.
    string leaderCommandAddress() const;

    // Return the state of the lead peer. Returns UNKNOWN if there is no leader, or if we are the leader.
    // Does not block.
    SQLiteNodeState leaderState() const;

    // Returns true if at least half of our full (non-permafollower) peers have subscribed to us. A peer only receives
    // the transaction stream once it's subscribed, so this answers "would a transaction I commit right now reach most
    // of the cluster?"
    // Can block.
    bool majorityOfFollowersSubscribed() const;

    // Tell the node a commit has been made by another thread, so that we can interrupt our poll loop if we're waiting
    // for data, and send the new commit.
    // Does not block.
    void notifyCommit() const;

    // Prepare a set of sockets to wait for read/write.
    // Can block.
    void prePoll(fd_map& fdm) const;

    // Call this to check if the node's completed shutting down.
    // Can block.
    bool shutdownComplete() const;

    // Call this if you want to shut down the node. Returns true if shutdown was initiated,
    // false if shutdown was already happening.
    bool beginShutdown();

    // kill all peer connections on this node.
    void kill();

    // Handle any read/write events that occurred.
    void postPoll(fd_map& fdm, uint64_t& nextActivity);

    // Register a handler for otherwise unrecognized peer messages. Handlers run on the sync thread with _stateMutex
    // held, after normal peer validation. They must not block or call methods that acquire _stateMutex.
    void registerMessageHandler(const string& messageName, MessageHandler handler);

    // Queue a message with the normal cluster headers. Only call from sync-thread callbacks with _stateMutex held;
    // this deliberately does not acquire the lock again. Does not wait for the peer to receive the message.
    void sendMessageToPeer(SQLitePeer* peer, const SData& message);

    // Constructor/Destructor
    SQLiteNode(SQLiteServer& server, const shared_ptr<SQLitePool>& dbPool, const string& name, const string& host,
               const string& peerList, atomic<int>& configuredPriority, atomic<uint64_t>& maxOutstandingWALFrames,
               uint64_t firstTimeout, const string& version, const string& commandPort = "localhost:8890");
    ~SQLiteNode();

    // Updates the internal state machine. Returns true if it wants immediate re-updating. Returns false to indicate it
    // would be a good idea for the caller to read any new commands or traffic from the network.
    bool update();

    // Look up the correct peer by the name it supplies in a LOGIN
    // message. Does not lock, but this method is const and all it does is
    // access _peerList and peer->name, both of which are const. So it is safe
    // to call from other public functions.
    SQLitePeer* getPeerByName(const string& name) const;

    // This changes the current node priority and broadcasts that to all other nodes.
    int setPriority(int newPriority);

private:
    using ReplicationQueue = map<SQLite::CommitID, pair<SQLitePeer*, SData>>;

    // The minimum frequency of FOLLOWER_STATUS messages we'll send when following, back to leader, to indicate our own current synchronization state.
    // This is expressed as "every Nth message", where e.g., if MIN_APPROVE_FREQUENCY is 10, we will respond to at least every 10th TRANSACTION message.
    static const size_t MIN_APPROVE_FREQUENCY;

    // We only allow ourselves to go so far ahead of the most recent contiguous commit.
    static const uint64_t MAX_REPLICATION_AHEAD;

    static const vector<SQLitePeer*> _initPeers(const string& peerList);

    struct PendingSubscription
    {
        SQLite::CommitState from;
        uint64_t through;
        uint64_t deadline;
        vector<SData> live;
        size_t payloadBytes = 0;
    };
    void _finishSubscription(SQLitePeer* peer, const PendingSubscription& subscription);

    struct PendingSynchronization
    {
        SQLite::CommitID through;
        SQLite::CommitID peerCommitCount;
    };

    // Queue a SYNCHRONIZE message based on the current state of the node, thread-safe, but you need to pass the
    // *correct* DB for the thread that's making the call (i.e., you can't use the node's internal DB from a worker
    // thread with a different DB object) - which is why this is static.
    static void _queueSynchronize(const SQLiteNode* const node, SQLitePeer* peer, SQLite& db, SData& response, bool sendAll, uint64_t timeoutAfterUS = 0,
                                  const PendingSubscription* subscription = nullptr);

    bool _isNothingBlockingShutdown() const;
    bool _majoritySubscribed() const;

    Socket* _acceptSocket();

    // Add required headers for messages being sent to peers.
    SData _addPeerHeaders(SData message);

    void _changeState(SQLiteNodeState newState);

    string _getLostQuorumLogMessage() const;

    // Extracts the GUID from a message's transaction hash, or returns empty for a blank journal entry.
    // Throws if a nonblank hash does not have the GUID:SHA1 lengths and separator position.
    static string _getTransactionGUID(const string& hash);
    static SQLite::ReplicationInfo _getReplicationInfo(const SData& message);

    void _enqueueReplication(SQLitePeer* peer, SData message);
    void _failReplication(SQLitePeer* peer, const SData& command, const string& reason);
    bool _useParallelReplication() const;

    // Called with _replicateMutex held. Only commits whose required snapshots are already present are allowed to
    // use a replication thread.
    ReplicationQueue::iterator _nextReplication();

    // Handlers for transaction messages.
    void _handleBeginTransaction(SQLite& db, SQLitePeer* peer, const SData& message);

    // Applies the transaction in `message` to `db`, and periodically reports our commit count back to leader. Returns
    // false if the transaction couldn't be prepared, in which case it has been rolled back.
    bool _handlePrepareTransaction(SQLite& db, SQLitePeer* peer, const SData& message, uint64_t dequeueTime);
    int _handleCommitTransaction(SQLite& db, SQLitePeer* peer, const uint64_t commandCommitCount, const string& commandCommitHash);

    void _markPeerForked(SQLitePeer* peer);

    // Called when we first establish a connection with a new peer
    void _onConnect(SQLitePeer* peer);

    // Called when we lose connection with a peer
    void _onDisconnect(SQLitePeer* peer);
    void _onLeaderLoss();

    // Called when the peer sends us a message; throw an SException to reconnect.
    void _onMESSAGE(SQLitePeer* peer, const SData& message);
    void _onPeerError(SQLitePeer* peer, bool socketError = false);
    void _reconnectAll();
    void _reconnectPeer(SQLitePeer* peer);
    void _recvSynchronize(SQLitePeer* peer, const SData& message);
    bool _updateSynchronization();
    void _finishSynchronization(SQLite::CommitID peerCommitCount);

    // Stores the `CommandPortBlocked` header from a LOGIN or STATE message on the peer.
    void _updatePeerCommandPortBlocked(SQLitePeer* peer, const SData& message);

    // Only experimental HC-Tree nodes with -parallelCommits use up to 16 replication threads.
    // All other nodes apply replicated commits serially on one thread.
    void _replicate(size_t threadID);
    void _startReplication();
    void _stopReplication();

    void _onReplicationError(SQLite& db, SQLitePeer* peer, const SData& command, const string& reason);

    // Replicates any transactions that have been made on our database by other threads to peers.
    void _sendOutstandingTransactions();
    void _sendStandupResponse(SQLitePeer* peer, const SData& message);
    void _sendPING(SQLitePeer* peer);

    // Broadcasts our current state, priority, and command port block status to all peers.
    void _sendSTATE();
    void _sendToAllPeers(const SData& message);
    void _sendToPeer(SQLitePeer* peer, const SData& message);

    // Choose the best peer to synchronize from. If no other peer is logged in, or no logged in peer has a higher
    // commitCount that we do, this will return null.
    void _updateSyncPeer();

    void _updateCommandPortForReplicationLag();

    // If the outstanding wal frames to checkpoint goes over outstandingFramesToCheckpoint, we will close the command port
    // since otherwise commands processed will be slow. Once the frames drop below the level, the command port is reopened.
    // 0 disables this behavior.
    void _updateCommandPortForWALSize(uint64_t outstandingFramesToCheckpoint);

    void _dieIfForkedFromCluster();

    void _processPeerMessages(uint64_t& nextActivity, SQLitePeer* peer, bool unlimited = false);

    const string _commandAddress;
    const string _name;
    const string _host;
    const vector<SQLitePeer*> _peerList;

    // When the node starts, it is not ready to serve requests without first connecting to the other nodes and checking
    // that it is up-to-date. The server owns the configured priority so it survives detach/attach cycles.
    atomic<int>& _configuredPriority;

    // The server owns this limit so it can be changed at runtime and survives detach/attach cycles.
    atomic<uint64_t>& _maxOutstandingWALFrames;

    // Tracks whether this node has seen at least one peer running the same version as itself.
    // We use this along with _haveBeenWAITING to determine when to restore the node's original priority after startup.
    // This prevents a node started on the wrong (perhaps out-of-date) version from taking over leadership and thus having
    // the entirety of traffic to the cluster directed to it.
    bool _haveSeenPeerOnSameVersion = false;

    // Tracks whether this node has ever entered the WAITING state during its lifecycle.
    // We will avoid having a high priority until after synchronization is complete becuase if we are the expected leader,
    // with the highest priority, the secondary leader will stand down when it sees us online. However, if synchronization
    // is not complete, this can leave the cluster with no leader for a long time. We will never go WAITING until we've run
    // through synchronization once, so this avoids that scenario.
    bool _haveBeenWAITING = false;

    // A string representing an address (i.e., `127.0.0.1:80`) where this server accepts commands. I.e., "the command port".
    unique_ptr<Port> _port;

    // Our version string. Supplied by constructor.
    const string _version;

    // These are sockets that have been accepted on the node port but have not yet been associated with a peer (because
    // they need to send a LOGIN message with their name first).
    set<Socket*> _unauthenticatedIncomingSockets;

    // This is just here to allow `poll` to get interrupted when there are new commits to send. We don't want followers
    // to wait up to a full second for them.
    mutable SSynchronizedQueue<bool> _commitsToSend;

    // Handle to the underlying database that we write to. This should also be passed to an SQLiteCore object that can
    // actually perform some action on the DB.
    SQLite& _db;

    // This is a pool of DB handles that this node can use for any DB access it needs. Currently, it hands them out to
    // replication threads as required. It's passed in via the constructor.
    shared_ptr<SQLitePool> _dbPool;

    // Set to true to indicate we're attempting to shut down.
    atomic<bool> _isShuttingDown;

    // When we spontaneously lose quorum (due to an unexpected node disconnection) we log the time. Later, if we detect we've forked,
    // We show this time in a log line as a diagnostic message.
    atomic<uint64_t> _lastLostQuorum = 0;

    // Owned by the sync thread. The largest ID broadcast can be ahead of the contiguous journal prefix.
    uint64_t _highestBroadcastID = 0;
    map<SQLitePeer*, PendingSubscription> _pendingSubscriptions;

    // Pointer to the peer that is the leader. Null if we're the leader, or if we don't have a leader yet.
    atomic<SQLitePeer*> _leadPeer;

    map<string, MessageHandler> _messageHandlers;

    // We can spin up threads to handle responding to `SYNCHRONIZE` messages out-of-band. We want to make sure we don't
    // shut down in the middle of running these, so we keep a count of them.
    atomic<size_t> _pendingSynchronizeResponses = 0;

    // Our priority, with respect to other nodes in the cluster. This is passed in to our constructor. The node with
    // the highest priority in the cluster will attempt to become the leader.
    // This is the same as `_configuredPriority` most of the time except when we're first starting up and synchronizing,
    // or when we're standingdown.
    // Remove. See: https://github.com/Expensify/Expensify/issues/208449
    atomic<int> _priority;

    // Server that implements `SQLiteServer` interface.
    SQLiteServer& _server;

    // Our current State.
    atomic<SQLiteNodeState> _state;

    // Keeps track if we have closed the command port for commits fallen behind.
    bool _blockedCommandPortForBeingBehind{false};

    // Keeps track if we have closed the command port because the WAL needs checkpointing.
    bool _blockedCommandPortForWALSize{false};

    // The command port block status we last broadcast to peers, so we can tell them as soon as it changes.
    bool _lastSentCommandPortBlocked{false};

    // This is an integer that increments every time we change states. This is useful for responses to state changes
    // (i.e., approving standup) to verify that the messages we're receiving are relevant to the current state change,
    // and not stale responses to old changes.
    int _stateChangeCount;

    // This is the mutex we lock any time we change any internal state variables.
    mutable shared_mutex _stateMutex;

    // Timestamp that, if we pass with no activity, we'll give up on our current state, and start over from SEARCHING.
    uint64_t _stateTimeout;

    // The peer that we'll synchronize from.
    // Remove. See: https://github.com/Expensify/Expensify/issues/208439
    SQLitePeer* _syncPeer;

    // Reserve a separate pooled handle for plugin state-change callbacks so state transitions never wait for a lease.
    SQLiteScopedHandle pluginDB;

    vector<thread> _replicateThreads;
    mutex _replicateMutex;
    condition_variable _replicateCV;

    // Only the sync thread changes the batch. Hold _replicateMutex when publishing it to the workers.
    optional<PendingSynchronization> _pendingSynchronization;

    // Keep IDs reserved through application and out-of-order completion until contiguous progress covers them.
    ReplicationQueue _replicateQueue;

    // Each commit is dependent upon a particular snapshot. We store these in order with the snapshot included to
    // make it easy to tell when we cannot yet apply a commit (when we do not have the required snapshot yet).
    set<pair<SQLite::HCTJournalSnapshotID, SQLite::CommitID>> _replicationDependencies;
    set<SQLite::CommitID> _inFlightCommitIDs;
    string _replicationError;
    atomic<bool> _replicateAbort{false};
    atomic<chrono::steady_clock::time_point> _replicateThreadShouldExitTime{};
};
