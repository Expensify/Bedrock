#include "SQLiteNode.h"
#include "sqlitecluster/SQLite.h"

#include <unistd.h>
#include <format>
#include <charconv>
#include <limits>

#include <libstuff/libstuff.h>
#include <libstuff/SRandom.h>
#include <libstuff/SQResult.h>
#include <sqlitecluster/SQLiteCommand.h>
#include <sqlitecluster/SQLitePeer.h>
#include <sqlitecluster/SQLiteServer.h>
#include <plugins/Compression.h>
#include "BedrockMetrics.h"

// Convenience class for maintaining connections with a mesh of peers
#define PDEBUG(_MSG_) SDEBUG("->{" << peer->name << "} " << _MSG_)
#define PINFO(_MSG_) SINFO("->{" << peer->name << "} " << _MSG_)
#define PHMMM(_MSG_) SHMMM("->{" << peer->name << "} " << _MSG_)
#define PWARN(_MSG_) SWARN("->{" << peer->name << "} " << _MSG_)

// Introduction
// ------------
// SQLiteNode builds atop SQLite to provide a distributed transactional SQL database. It establishes and maintains
// connections with all peers: if any connection fails, it forever attempts to re-establish.
//
// FIXME: Handle the case where two nodes have conflicting databases. Should find where they fork, tag the affected
//        accounts for manual review, and adopt the higher-priority
//
// FIXME: Leader should detect whether any followers fall out of sync for any reason, identify/tag affected accounts, and
//        re-synchronize.
//
// FIXME: Add test to measure how long it takes for leader to stabilize.
//
// *** REPLICATION MESSAGES ***
// TRANSACTION:         A complete transaction: the follower applies it and commits it, with no second message needed.
//                      A leader only ever broadcasts a transaction it has already committed itself, so there is nothing
//                      it could later ask the follower to take back, and a follower never holds a prepared transaction
//                      between two messages.
//
// *** DOCUMENTATION OF MESSAGE FIELDS ***
// Note: Yes, two of these fields start with lowercase chars.
// CommitCount:      The highest contiguous committed transaction ID in the DB. This can be higher than any transaction
//                   currently being handled. This exists to answer the question "how much data does this peer have?"
//                   and not to communicate any information about a specific transaction in progress.
// HashCommitID:     The highest nonblank committed transaction ID (0 if none). Defaults to CommitCount when absent.
// Hash:             The hash corresponding to HashCommitID. Blank rows advance CommitCount only.
// ID:               The ID of the transaction currently being operated on. It is the same type of information as
//                   "CommitCount", but not necessarily for the most recent transaction in the DB. Takes precedence
//                   over the legacy NewCount field when both are present.
// NewHash:          Hash, but for "ID" instead of "CommitCount".
//                   Proposal: rename to "currentTransactionHash".
// NewCount:         Deprecated alias of ID. Sent for older peers and accepted only when ID is absent.
//                   Remove once all peers support ID.
// Snapshot:         Minimum contiguous commit ID required before replaying this transaction. Defaults to ID - 1.
// State:            The state of the peer sending the message (i.e., SEARCHING, LEADING).
// Version:          The version string of the node sending the message.
// Permafollower:    Boolean value (string "true" or "false") indicating if the node sending the message is a
//                   permafollower.
// Priority:         The priority of the node. 0 for permafollowers.
// CommandPortBlocked: Boolean value (string "true" or "false") sent with LOGIN and STATE, indicating if the node sending
//                   the message has its command port blocked. Peers don't forward commands to a node that's blocked.
// StateChangeCount: The number of state changes that this node has performed since startup. This is useful because
//                   it's sent at STANDINGUP, and parroted back by followers with an "approve" or "deny". This allows
//                   the leader to confirm that these responses were in fact sent in response to the correct message,
//                   and not some old out-of-date message from the past.
// Response:         Sent in STANDUP_RESPONSE, either "approve" or "deny".
// NumCommits:       With a "SYNCHRONIZE_RESPONSE" message, indicates the number of commits returned.
// leaderSendTime:   Timestamp in microseconds that leader sent a message, for performance analysis.

#undef SLOGPREFIX
#define SLOGPREFIX "{" << _name << "/" << SQLiteNode::stateName(_state) << "} "

SQLiteNode* SQLiteNode::KILLABLE_SQLITE_NODE{0};
atomic<bool> SQLiteNode::NODE_KILLED{false};

// Initializations for static vars.
const uint64_t SQLiteNode::RECV_TIMEOUT{STIME_US_PER_S* 30};

const size_t SQLiteNode::MIN_APPROVE_FREQUENCY{10};
const size_t SQLiteNode::PARALLEL_REPLICATION_THREADS{
    // This is fairly arbitrary, and open to later adjustment. Use half the cores available on the machine,
    // but at least 2 and not more than 16 threads.
    clamp<size_t>(thread::hardware_concurrency() / 2, 2, 16)
};
const uint64_t SQLiteNode::MAX_REPLICATION_AHEAD{4096};
static constexpr auto SOCKET_ERROR_REASON = "socket error";

const vector<SQLitePeer*> SQLiteNode::_initPeers(const string& peerListString)
{
    // Make the logging macro work in the static initializer.
    auto _name = "init";
    SQLiteNodeState _state = SQLiteNodeState::UNKNOWN;

    vector<SQLitePeer*> peerList;
    list<string> parsedPeerList = SParseList(peerListString);
    for (const string& peerString : parsedPeerList) {
        // Get the params from this peer, if any
        string host;
        STable params;
        SASSERT(SParseURIPath(peerString, host, params));
        string name = SGetDomain(host);
        if (params.find("nodeName") != params.end()) {
            name = params["nodeName"];
        }

        // Create a new peer and ready it for connection
        SASSERT(SHostIsValid(host));
        SINFO("Adding peer #" << peerList.size() << ": " << name << " (" << host << "), " << SComposeJSONObject(params));
        SQLitePeer* peer = new SQLitePeer(name, host, params, peerList.size() + 1);

        // Wait up to 1s before trying the first time
        peer->nextReconnect = STimeNow() + SRandom::rand64() % STIME_US_PER_S;
        peerList.push_back(peer);
    }

    // Sort the peerList by name so we can get peers by name efficiently with binary search
    sort(peerList.begin(), peerList.end(),
         [](const SQLitePeer* peer1, const SQLitePeer* peer2) {
        return peer1->name < peer2->name;
                                                                                                       });

    return peerList;
}

SQLiteNode::SQLiteNode(SQLiteServer& server, const shared_ptr<SQLitePool>& dbPool, const string& name,
                       const string& host, const string& peerList, atomic<int>& configuredPriority,
                       atomic<uint64_t>& maxOutstandingWALFrames, uint64_t firstTimeout, const string& version,
                       const string& commandPort)
    : STCPManager(),
    _commandAddress(commandPort),
    _name(name),
    _host(host),
    _peerList(_initPeers(peerList)),
    _configuredPriority(configuredPriority),
    _maxOutstandingWALFrames(maxOutstandingWALFrames),
    _port(_host.empty() ? nullptr : openPort(_host)),
    _version(version),
    _db(dbPool->getBase()),
    _dbPool(dbPool),
    _isShuttingDown(false),
    _leadPeer(nullptr),
    _priority(-1),
    _server(server),
    _state(SQLiteNodeState::UNKNOWN),
    _stateChangeCount(0),
    _stateTimeout(STimeNow() + firstTimeout),
    _syncPeer(nullptr),
    pluginDB(*dbPool, dbPool->getIndex())
{
    KILLABLE_SQLITE_NODE = this;
    SASSERT(_configuredPriority >= 0);

    // Get this party started
    _changeState(SQLiteNodeState::SEARCHING);
}

SQLiteNode::~SQLiteNode()
{
    _stopReplication();
    // Clean up all the sockets and peers
    for (Socket* socket : _unauthenticatedIncomingSockets) {
        delete socket;
    }
    _unauthenticatedIncomingSockets.clear();

    for (SQLitePeer* peer : _peerList) {
        delete peer;
    }
}

SQLite::ReplicationInfo SQLiteNode::_getReplicationInfo(const SData& message)
{
    const SQLite::CommitID id = SToUInt64(message.isSet("ID") ? message["ID"] : message["NewCount"]);
    if (!id) {
        STHROW("invalid transaction ID");
    }
    const SQLite::HCTJournalSnapshotID snapshot = message.isSet("Snapshot") ? SToUInt64(message["Snapshot"]) : id - 1;
    if (snapshot >= id) {
        STHROW("invalid Snapshot");
    }
    return {id, snapshot};
}

void SQLiteNode::_enqueueReplication(SQLitePeer* peer, SData message)
{
    const auto info = _getReplicationInfo(message);
    if (!message.isSet("NewHash")) {
        STHROW("missing NewHash");
    }
    if (message["NewHash"].empty() && !message.content.empty()) {
        STHROW("blank journal entry has a nonblank query");
    }
    message["ID"] = to_string(info.commitID);
    message["Snapshot"] = to_string(info.hctJournalSnapshotID);
    bool inserted;
    {
        lock_guard<mutex> lock(_replicateMutex);
        if (_replicateThreadShouldExitTime.load() != chrono::steady_clock::time_point{} || _replicateAbort) {
            STHROW("replication is stopping");
        }
        inserted = info.commitID > _db.getCommitCount() &&
            _replicateQueue.try_emplace(info.commitID, peer, move(message)).second;
        if (inserted && _useParallelReplication()) {
            _replicationDependencies.emplace(info.hctJournalSnapshotID, info.commitID);
        }
    }
    if (!inserted) {
        PWARN("Duplicate transaction " << info.commitID << " from " << peer->name << ", marking peer as forked.");
        _sendToPeer(peer, SData("FORKED"));
        _markPeerForked(peer);
        return;
    }
    _startReplication();
    if (!_pendingSynchronization.has_value() || info.commitID <= _pendingSynchronization->through) {
        _replicateCV.notify_one();
    }
}

bool SQLiteNode::_useParallelReplication() const
{
    return _db.isExperimentalHCTree() && SQLite::parallelCommits;
}

SQLiteNode::ReplicationQueue::iterator SQLiteNode::_nextReplication()
{
    const auto exitTime = _replicateThreadShouldExitTime.load();
    if (_replicateAbort || (exitTime != chrono::steady_clock::time_point{} && exitTime < chrono::steady_clock::now())) {
        return _replicateQueue.end();
    }
    const SQLite::CommitID contiguous = _db.getCommitCount();
    // Keep live writers behind the approval while the sync thread needs the exclusive lock to enter FOLLOWING.
    const auto through = _pendingSynchronization.has_value() ? _pendingSynchronization->through : numeric_limits<SQLite::CommitID>::max();
    if (contiguous >= through) {
        return _replicateQueue.end();
    }
    if (!_useParallelReplication()) {
        const auto first = _replicateQueue.begin();
        if (!_inFlightCommitIDs.empty() || first == _replicateQueue.end()) {
            return _replicateQueue.end();
        }
        if (first->first != contiguous + 1) {
            return _replicateQueue.end();
        }
        return first;
    }
    for (const auto& [snapshot, id] : _replicationDependencies) {
        if (snapshot > contiguous) {
            break;
        }
        if (id <= through && id - contiguous <= MAX_REPLICATION_AHEAD) {
            return _replicateQueue.find(id);
        }
    }
    return _replicateQueue.end();
}

void SQLiteNode::_startReplication()
{
    if (!_replicateThreads.empty()) {
        return;
    }
    try {
        const size_t count = _useParallelReplication() ? PARALLEL_REPLICATION_THREADS : 1;
        for (size_t i = 0; i < count; ++i) {
            _replicateThreads.emplace_back(&SQLiteNode::_replicate, this, i);
        }
    } catch (...) {
        _stopReplication();
        throw;
    }
}

void SQLiteNode::_stopReplication()
{
    {
        // Allow 10 seconds for remaining replication threads to finish before we give up and empty the queue.
        lock_guard<mutex> lock(_replicateMutex);
        _replicateThreadShouldExitTime.store(chrono::steady_clock::now() + chrono::seconds(10));
    }
    _replicateCV.notify_all();
    for (auto& worker : _replicateThreads) {
        worker.join();
    }
    _replicateThreads.clear();
    lock_guard<mutex> lock(_replicateMutex);
    _pendingSynchronization.reset();
    if (!_replicateQueue.empty()) {
        SWARN("Discarding " << _replicateQueue.size() << " pending replication entries at shutdown");
        _replicateQueue.clear();
    }
    _replicationDependencies.clear();
    SASSERT(_inFlightCommitIDs.empty());
    _replicateThreadShouldExitTime.store(chrono::steady_clock::time_point{});
    _replicateAbort = false;
    _replicationError.clear();
}

void SQLiteNode::_replicate(size_t threadID)
{
    SInitialize("replication" + to_string(threadID));
    try {
        SQLiteScopedHandle dbScope(*_dbPool, _dbPool->getIndex(false));
        SQLite& db = dbScope.db();
        while (true) {
            SQLitePeer* peer = nullptr;
            SData command;
            SQLite::CommitID commitID = 0;
            {
                unique_lock<mutex> lock(_replicateMutex);
                while (true) {
                    const auto next = _nextReplication();
                    if (next != _replicateQueue.end()) {
                        commitID = next->first;
                        peer = next->second.first;
                        command = move(next->second.second);
                        _replicationDependencies.erase({command.calcU64("Snapshot"), commitID});
                        _inFlightCommitIDs.emplace(commitID);
                        break;
                    }
                    const auto exitTime = _replicateThreadShouldExitTime.load();
                    if (_replicateAbort || (exitTime != chrono::steady_clock::time_point{} &&
                                            (_inFlightCommitIDs.empty() || exitTime < chrono::steady_clock::now()))) {
                        return;
                    }
                    if (exitTime != chrono::steady_clock::time_point{}) {
                        _replicateCV.wait_for(lock, chrono::milliseconds(10));
                    } else {
                        _replicateCV.wait(lock);
                    }
                }
            }
            const uint64_t dequeueTime = STimeNow();
            try {
                db.setAbortRef(_replicateAbort);
                try {
                    const uint64_t retryDeadline = STimeNow() + RECV_TIMEOUT;
                    while (true) {
                        if (_replicateAbort) {
                            STHROW("replication aborted");
                        }
                        _handleBeginTransaction(db, peer, command);
                        if (!_handlePrepareTransaction(db, peer, command, dequeueTime)) {
                            STHROW("prepare failed");
                        }
                        const int result = _handleCommitTransaction(db, peer, commitID, command["NewHash"]);
                        if (result == SQLITE_OK) {
                            break;
                        }
                        db.rollback();
                        const auto exitTime = _replicateThreadShouldExitTime.load();
                        if (result != SQLITE_BUSY_SNAPSHOT || !db.isExperimentalHCTree() || STimeNow() >= retryDeadline ||
                            (exitTime != chrono::steady_clock::time_point{} && exitTime < chrono::steady_clock::now())) {
                            STHROW("commit failed: " + to_string(result));
                        }
                        this_thread::sleep_for(chrono::milliseconds(1));
                    }
                } catch (const exception& e) {
                    _onReplicationError(db, peer, command, e.what());
                } catch (...) {
                    _onReplicationError(db, peer, command, "unknown exception");
                }
                db.clearAbortRef();
            } catch (const exception& e) {
                db.clearAbortRef();
                _failReplication(peer, command, e.what());
            } catch (...) {
                db.clearAbortRef();
                _failReplication(peer, command, "unknown exception processing replication");
            }
            {
                lock_guard<mutex> lock(_replicateMutex);
                _inFlightCommitIDs.erase(commitID);
                _replicateQueue.erase(_replicateQueue.begin(), _replicateQueue.upper_bound(_db.getCommitCount()));
            }
            _replicateCV.notify_all();
            notifyCommit();
        }
    } catch (const exception& e) {
        _failReplication(nullptr, SData{}, e.what());
    } catch (...) {
        _failReplication(nullptr, SData{}, "unknown exception acquiring replication handle");
    }
}

void SQLiteNode::_onReplicationError(SQLite& db, SQLitePeer* peer, const SData& command, const string& reason)
{
    db.rollback();
    _failReplication(peer, command, reason);
}

void SQLiteNode::_failReplication(SQLitePeer* peer, const SData& command, const string& reason)
{
    {
        lock_guard<mutex> lock(_replicateMutex);
        if (_replicateAbort) {
            return;
        }
        if (!peer && !_replicateQueue.empty()) {
            peer = _replicateQueue.begin()->second.first;
        }
        _replicationError = reason;
        _replicateAbort = true;
        _replicateQueue.clear();
        _replicationDependencies.clear();
    }
    _replicateCV.notify_all();
    notifyCommit();
    SWARN("Error replicating, rolling back and reconnecting", {
        {"peer", peer ? peer->name : "unknown"},
        {"message", !command.empty() ? command.methodLine : ""},
        {"reason", reason}
    });

    if (peer) {
        SData reconnect("RECONNECT");
        reconnect["Reason"] = reason;
        _sendToPeer(peer, reconnect);
        peer->shutdownSocket();
    }
}

bool SQLiteNode::beginShutdown()
{
    unique_lock<decltype(_stateMutex)> uniqueLock(_stateMutex);
    // Ignore redundant
    if (!_isShuttingDown) {
        // Start graceful shutdown
        SINFO("Beginning graceful shutdown.");
        _isShuttingDown = true;
        return true;
    }

    return false;
}

bool SQLiteNode::_isNothingBlockingShutdown() const
{
    // Don't shutdown if in the middle of a transaction
    if (_db.insideTransaction()) {
        return false;
    }

    if (_pendingSynchronizeResponses) {
        return false;
    }

    for (const auto& peer : _peerList) {
        if (peer->remainingDataToSend()) {
            SINFO("Peer " << peer->name << " has data left to send.");
            return false;
        }
    }

    return true;
}

bool SQLiteNode::shutdownComplete() const
{
    shared_lock<decltype(_stateMutex)> sharedLock(_stateMutex);

    // First even see if we're shutting down
    if (!_isShuttingDown) {
        return false;
    }

    // Not complete unless we're SEARCHING, SYNCHRONIZING, or WAITING
    if (_state > SQLiteNodeState::WAITING) {
        // Not in a shutdown state
        SINFO("Can't graceful shutdown yet because state=" << stateName(_state) << ".");
        return false;
    }

    // Finally, make sure nothing is blocking shutdown
    if (_isNothingBlockingShutdown()) {
        SINFO("Graceful shutdown is complete");
        return true;
    } else {
        // Not done yet
        SINFO("Can't graceful shutdown yet because waiting on commands.");
        return false;
    }
}

SQLiteNodeState SQLiteNode::getState() const
{
    // Note: this can skip locking because it only accesses a single atomic variable, which makes it safe to call in
    // private methods.
    return _state;
}

int SQLiteNode::getPriority() const
{
    // Note: this can skip locking because it only accesses a single atomic variable, which makes it safe to call in
    // private methods.
    return _priority;
}

void SQLiteNode::setShutdownPriority()
{
    SINFO("Setting priority to 1.");
    unique_lock<decltype(_stateMutex)> uniqueLock(_stateMutex);
    _priority = 1;

    if (_state == SQLiteNodeState::LEADING) {
        SINFO("Will stop leading.");
    } else {
        _sendSTATE();
    }
    SINFO("SHUTDOWN Priority changed");
}

const string SQLiteNode::getLeaderVersion() const
{
    shared_lock<decltype(_stateMutex)> sharedLock(_stateMutex);
    if (_state == SQLiteNodeState::LEADING || _state == SQLiteNodeState::STANDINGDOWN) {
        return _version;
    } else if (_leadPeer) {
        return _leadPeer.load()->version;
    }
    return "";
}

uint64_t SQLiteNode::getCommitCount() const
{
    // Note: this can skip locking because it only accesses a single atomic variable, which makes it safe to call in
    // private methods. (Yes, SQLite::SharedData::getCommitCount is atomic, go check).
    return _db.getCommitCount();
}

uint64_t SQLiteNode::getOutstandingFramesToCheckpoint() const
{
    // Note: this can skip locking because it only accesses a single atomic variable, which makes it safe to call in
    // private methods.
    return _db.getOutstandingFramesToCheckpoint();
}

void SQLiteNode::_sendOutstandingTransactions()
{
    auto transactions = _db.popCommittedTransactions();
    if (transactions.empty() && _pendingSubscriptions.empty()) {
        return;
    }
    string sendTime = to_string(STimeNow());
    for (auto& i : transactions) {
        uint64_t id = i.first;
        // Every transaction we send has already committed here, so it goes out as a single TRANSACTION that the
        // follower applies and commits on its own.
        SData transaction("TRANSACTION");
        transaction["ID"] = to_string(id);
        transaction["NewCount"] = transaction["ID"];
        transaction["NewHash"] = i.second.hash;
        transaction["Snapshot"] = to_string(i.second.snapshot);
        transaction["leaderSendTime"] = sendTime;
        transaction.content = move(i.second.query);

        // Allows us to easily figure out how far behind followers are by analyzing the logs.
        SINFO("Sending transaction " << id << " to followers");
        const SData withHeaders = _addPeerHeaders(transaction);
        for (auto* peer : _peerList) {
            if (!peer->forked && peer->subscribed && id > peer->liveAfterID) {
                peer->sendMessage(withHeaders);
            }
        }
        for (auto it = _pendingSubscriptions.begin(); it != _pendingSubscriptions.end();) {
            auto& pending = it->second;
            if (id > pending.through) {
                // A slow join must not retain an unbounded copy of the live stream.
                pending.payloadBytes += transaction.content.size();
                if (pending.live.size() >= MAX_REPLICATION_AHEAD || pending.payloadBytes > 64 * 1024 * 1024) {
                    _reconnectPeer(it->first);
                    it = _pendingSubscriptions.erase(it);
                    continue;
                }
                pending.live.push_back(transaction);
            }
            ++it;
        }
        _highestBroadcastID = max(_highestBroadcastID, id);
    }
    for (auto it = _pendingSubscriptions.begin(); it != _pendingSubscriptions.end();) {
        auto* peer = it->first;
        const auto& pending = it->second;
        if (peer->forked || !peer->loggedIn || STimeNow() >= pending.deadline) {
            _reconnectPeer(peer);
        } else if (_db.getCommitCount() < pending.through) {
            ++it;
            continue;
        } else {
            try {
                _finishSubscription(peer, pending);
            } catch (const SException& e) {
                PWARN("Failed final synchronization: " << e.what());
                _reconnectPeer(peer);
            }
        }
        it = _pendingSubscriptions.erase(it);
    }
}

void SQLiteNode::_finishSubscription(SQLitePeer* peer, const PendingSubscription& subscription)
{
    SData response("SUBSCRIPTION_APPROVED");
    _queueSynchronize(this, peer, _db, response, true, RECV_TIMEOUT / 2, &subscription);
    _sendToPeer(peer, response);
    if (response.isSet("hashMismatchNumber")) {
        _reconnectPeer(peer);
        return;
    }
    for (const auto& message : subscription.live) {
        _sendToPeer(peer, message);
    }
    peer->liveAfterID = subscription.through;
    peer->subscribed = true;
}

list<STable> SQLiteNode::getPeerInfo() const
{
    // This does not lock _stateMutex. It follows the rule in `SQLiteNode.h` that says:
    //  * Alternatively, a public `const` method that is a simple getter for an atomic property can skip the lock.
    // peer->getData is atomic internally, so we can treat `peer->getData()` as a simple getter for an atomic property.
    // _peerList is also `const` and so we can iterate this list safely regardless of the lock.
    // This makes this function a slightly more complex getter for an atomic property, but it's still safe to skip
    // The state lock here.
    list<STable> peerData;
    for (SQLitePeer* peer : _peerList) {
        peerData.emplace_back(peer->getData());
    }
    return peerData;
}

string SQLiteNode::getEligibleFollowerForForwardingAddress() const
{
    vector<string> validPeers;
    const string leaderVersion = getLeaderVersion();
    if (leaderVersion.empty()) {
        return "";
    }
    for (SQLitePeer* peer : _peerList) {
        // We want only nodes that are using the same version as leader and are currently followers, and that have their
        // command port open. A follower blocks its command port when it can't serve commands well (e.g., when it's far
        // behind leader), and it still accepts forwarded commands on its private port, so we have to skip it here.
        if (peer->version.load() != leaderVersion || peer->state.load() != SQLiteNodeState::FOLLOWING || peer->commandPortBlocked.load()) {
            continue;
        }
        validPeers.push_back(peer->name);
    }
    if (validPeers.empty()) {
        return "";
    }
    return getPeerByName(validPeers[rand() % validPeers.size()])->commandAddress.load();
}

// --------------------------------------------------------------------------
// State Machine
// --------------------------------------------------------------------------
// Here is a simplified state diagram showing the major state transitions:
//
//                              SEARCHING
//                                  |
//                            SYNCHRONIZING
//                                  |
//                               WAITING
//                    ___________/     \____________
//                   |                              |
//              STANDINGUP                     SUBSCRIBING
//                   |                              |
//                LEADING                       FOLLOWING
//                   |                              |
//             STANDINGDOWN                         |
//                   |___________       ____________|
//                               \     /
//                              SEARCHING
//
// In short, every node starts out in the SEARCHING state, where it simply tries
// to establish all its peer connections.  Once done, each node SYNCHRONIZES with
// the freshest peer, meaning they download whatever "commits" they are
// missing.  Then they WAIT until the highest priority node "stands up" to become
// the new "leader".  All other nodes then SUBSCRIBE and become "followers".  If the
// leader "stands down", then all followers unsubscribe and everybody goes back into
// the SEARCHING state and tries it all over again.
//
//
// State Transitions
// -----------------
// Each state transitions according to the following events and operates as follows:
bool SQLiteNode::update()
{
    if (NODE_KILLED) {
        SWARN("Killed, skipping update");
        return false;
    }

    _updateCommandPortForWALSize(getOutstandingFramesToCheckpoint());
    unique_lock<decltype(_stateMutex)> uniqueLock(_stateMutex);

    // Workers can catch up after we've already read the leader's last message.
    if (_blockedCommandPortForBeingBehind) {
        _updateCommandPortForReplicationLag();
    }

    // If we failed to open the port at creation time, try again on each upate.
    if (!_port && !_host.empty()) {
        _port = openPort(_host);
    }

    // Process the database state machine
    switch (_state) {
        /// - SEARCHING: Wait for a period and try to connect to all known
        ///     peers.  After a timeout, give up and go ahead with whoever
        ///     we were able to successfully connect to -- if anyone.  The
        ///     logic for this state is as follows:
        ///
        ///         if( no peers configured )             goto LEADING
        ///         if( !timeout )                        keep waiting
        ///         if( no peers connected )              goto LEADING
        ///         if( nobody has more commits than us ) goto WAITING
        ///         else send SYNCHRONIZE and goto SYNCHRONIZING
        ///
        case SQLiteNodeState::SEARCHING: {
            SASSERTWARN(!_syncPeer);
            SASSERTWARN(!_leadPeer);
            SASSERTWARN(!_db.isPrepared());

            // If we're trying to shut down, just do nothing, especially don't jump directly to leading and get stuck in an endless loop.
            if (_isShuttingDown) {
                // We need to exit here.
                return false; // Don't re-update
            }

            // If no peers, we're the leader, unless we're shutting down.
            if (_peerList.empty()) {
                SHMMM("No peers configured, jumping to LEADING");
                _priority = _configuredPriority.load();
                _changeState(SQLiteNodeState::LEADING);

                // Run `update` again immediately.
                return true;
            }

            // How many peers have we logged in to?
            size_t numFullPeers = 0;
            size_t numLoggedInFullPeers = 0;
            list<string> loggedInPeers;
            SQLitePeer* freshestPeer = nullptr;
            for (const auto& peer : _peerList) {
                // Count how many full peers (non-permafollowers) we have, and how many are logged in.
                // Note that the `permaFollower` property is const and this value will always be the same for a given peer.
                if (!peer->permaFollower) {
                    numFullPeers++;
                    if (peer->loggedIn) {
                        numLoggedInFullPeers++;
                    }
                }

                // Find the freshest non-broken peer (including permafollowers).
                if (peer->loggedIn) {
                    loggedInPeers.push_back(peer->name);
                    if (peer->forked) {
                        SWARN("Hash mismatch. Forked from peer " << peer->name << " so not considering it." << _getLostQuorumLogMessage());
                        continue;
                    }

                    // The freshest peer is the one that has the most commits. There can be ties here, they don't matter.
                    if (!freshestPeer || peer->commitCount > freshestPeer->commitCount) {
                        freshestPeer = peer;
                    }
                }
            }

            SINFO("Signed in to " << numLoggedInFullPeers << " of " << numFullPeers << " full peers (plus " << (_peerList.size() - numFullPeers) << " permafollowers): " << SComposeList(loggedInPeers));

            // We just keep searching until we are connected to at least half the full peers.
            // Note that `numLoggedInFullPeers == numFullPeers` is adequate to satisfy the cluster size, because we do not include ourselves in the cluster size.
            // For example, for a cluster of size 5, we have 4 peers. If we are logged into two of them, that means we are a group of three connected peers,
            // which is sufficient for quorum. In this case `if (2 * 2 < 4)` will return `false` and we will skip the `return false`.
            if (numLoggedInFullPeers * 2 < numFullPeers) {
                return false;
            }

            // The only way to not have a freshest peer, given that we've already checked that there should be peers, and that we're connected to at least half of
            // them, is if all of the peers that we're connected to have forked from us. In this case, the best course of action is to wait for a non-forked peer
            // to connect. If we have forked from too many peers, we can't get here, we'll have crashed.
            if (!freshestPeer) {
                SHMMM("Not connected to any non-forked peer. Retrying.");
                return false;
            }

            // If we're at or ahead of the freshest peer, we can move forward towards LEADING or FOLLOWING.
            if (_db.getCommitCount() >= freshestPeer->commitCount) {
                SINFO("Synchronized with the freshest peer '" << freshestPeer->name << "', WAITING.");
                _changeState(SQLiteNodeState::WAITING);

                // Run `update` again immediately.
                return true;
            }

            // Otherwise, the peer has a higher commit count than us, synchronize from it.
            SASSERTWARN(!_syncPeer);
            _updateSyncPeer();
            if (_syncPeer) {
                _sendToPeer(_syncPeer, SData("SYNCHRONIZE"));
                _changeState(SQLiteNodeState::SYNCHRONIZING);

                // Run `update` again immediately.
                return true;
            }

            // Wait on some network activity to see if we can fix this with a new peer login.
            SWARN("We have a fresher peer but couldn't get a sync peer, SEARCHING again.");
            return false;
        }

        /// - SYNCHRONIZING: Request one batch at a time. Only waiting for a response has a deadline.
        ///
        case SQLiteNodeState::SYNCHRONIZING: {
            if (_isShuttingDown) {
                _reconnectPeer(_syncPeer);
                _syncPeer = nullptr;
                _changeState(SQLiteNodeState::SEARCHING);
                return false;
            }

            SASSERTWARN(_syncPeer);
            SASSERTWARN(!_leadPeer);
            SASSERTWARN(!_db.isPrepared());
            if (_pendingSynchronization.has_value()) {
                return _updateSynchronization();
            }
            if (STimeNow() > _stateTimeout) {
                // Give up on synchronization; reconnect that peer and go searching
                SHMMM("Timed out while waiting for SYNCHRONIZE_RESPONSE, searching.");
                _reconnectPeer(_syncPeer);
                _syncPeer = nullptr;
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }
            break;
        }

        /// - WAITING: As the name implies, wait until something happens.  The
        ///     logic for this state is as follows:
        ///
        ///         loop across "LoggedIn" peers to find the following:
        ///             - freshest peer (most commits)
        ///             - highest priority peer
        ///             - current leader (might be STANDINGUP or STANDINGDOWN)
        ///         if( no peers logged in )
        ///             goto SEARCHING
        ///         if( a higher-priority LEADING leader exists )
        ///             send SUBSCRIBE and go SUBSCRIBING
        ///         if( the freshest peer has more commits han us )
        ///             goto SEARCHING
        ///         if( no leader and we're the highest prioriy )
        ///             clear "StandupResponse" on all peers
        ///             goto STANDINGUP
        ///
        case SQLiteNodeState::WAITING: {
            SASSERTWARN(!_syncPeer);
            SASSERTWARN(!_leadPeer);
            SASSERTWARN(!_db.isPrepared());

            if (_isShuttingDown) {
                // This can happen because of fast stand down.
                // If there are commands in `peek` when we start stand down, we will need to escalate those after stand down to the new leader.
                // So the sync node starts the process of going through:
                // LEADING -> STANDINGDOWN -> SEARCHING -> SYNCHRONIZING -> WAITING -> FOLLLOWING -> SEARCHING
                // However, if we complete the first part of this and get through STANDINGDOWN and there are *no* commands
                // left to handle, the node could be in any of SEARCHING, SYNCHRONIZING, WAITING, or FOLLOWING.
                // We switch to SEARCHING just for consistency, and exit.
                _changeState(SQLiteNodeState::SEARCHING);

                return false;
            }

            // Loop across peers and find the highest priority and leader
            int numFullPeers = 0;
            int numLoggedInFullPeers = 0;
            SQLitePeer* highestPriorityPeer = nullptr;
            SQLitePeer* freshestPeer = nullptr;
            SQLitePeer* currentLeader = nullptr;
            for (auto peer : _peerList) {
                if (peer->permaFollower) {
                    // Permafollowers are treated as ineligible for leader, etc.
                    continue;
                }

                if (peer->forked) {
                    // Forked nodes are treated as ineligible for leader, etc.
                    SHMMM("Not counting forked peer " << peer->name << " for freshest, highestPriority, or currentLeader.");
                    continue;
                }

                // Verify we're logged in
                ++numFullPeers;
                if (peer->loggedIn) {
                    // Verify we're still fresh
                    ++numLoggedInFullPeers;
                    if (!freshestPeer || peer->commitCount > freshestPeer->commitCount) {
                        freshestPeer = peer;
                    }

                    // See if it's the highest priority
                    if (!highestPriorityPeer || peer->priority > highestPriorityPeer->priority) {
                        highestPriorityPeer = peer;
                    }

                    // See if it is currently the leader (or standing up/down)
                    if (peer->state == SQLiteNodeState::STANDINGUP || peer->state == SQLiteNodeState::LEADING || peer->state == SQLiteNodeState::STANDINGDOWN) {
                        // Found the current leader
                        if (currentLeader) {
                            PHMMM("Multiple peers trying to stand up (also '" << currentLeader->name << "'), let's hope they sort it out.");
                        }
                        currentLeader = peer;
                    }
                }
            }

            // If there are no logged in peers, then go back to SEARCHING.
            if (!highestPriorityPeer) {
                // Not connected to any other peers
                SHMMM("Configured to have peers but can't connect to any, re-SEARCHING.");
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }
            SASSERT(highestPriorityPeer);
            SASSERT(freshestPeer);

            SDEBUG("Dumping evaluated cluster state: numLoggedInFullPeers=" << numLoggedInFullPeers << " freshestPeer=" << freshestPeer->name << " highestPriorityPeer=" << highestPriorityPeer->name << " currentLeader=" << (currentLeader ? currentLeader->name : "none"));

            // If there is already a leader that is higher priority than us,
            // subscribe -- even if we're not in sync with it.  (It'll bring
            // us back up to speed while subscribing.)
            if (currentLeader && _priority < highestPriorityPeer->priority && currentLeader->state == SQLiteNodeState::LEADING) {
                // Subscribe to the leader
                SINFO("Subscribing to leader '" << currentLeader->name << "'");
                _leadPeer = currentLeader;
                _sendToPeer(currentLeader, SData("SUBSCRIBE"));
                _changeState(SQLiteNodeState::SUBSCRIBING);
                return true; // Re-update
            }

            // No leader to subscribe to, let's see if there's anybody else
            // out there with commits we don't have.  Might as well synchronize
            // while waiting.
            if (freshestPeer->commitCount > _db.getCommitCount()) {
                // Out of sync with a peer -- resynchronize
                SHMMM("Lost synchronization while waiting; re-SEARCHING.");
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }

            // No leader and we're in sync, perhaps everybody is waiting for us
            // to stand up?  If we're higher than the highest priority, are using
            // a real priority and are not a permafollower, and are connected to
            // enough full peers to achieve quorum, we should be leader.
            if (!currentLeader && numLoggedInFullPeers * 2 >= numFullPeers &&
                _priority > 0 && _priority > highestPriorityPeer->priority) {
                // Yep -- time for us to stand up -- clear everyone's
                // last approval status as they're about to send them.
                SINFO("No leader and we're highest priority (over " << highestPriorityPeer->name << "), STANDINGUP");
                for (auto peer : _peerList) {
                    peer->standupResponse = SQLitePeer::Response::NONE;
                }
                _changeState(SQLiteNodeState::STANDINGUP);
                return true; // Re-update
            }

            // Otherwise, Keep waiting
            SDEBUG("Connected to " << numLoggedInFullPeers << " of " << numFullPeers << " full peers (" << _peerList.size()
                   << " with permafollowers), priority=" << _priority);
            break;
        }

        /// - STANDINGUP: We're waiting for peers to approve or deny our standup
        ///     request.  The logic for this state is:
        ///
        ///         if( at least one peer has denied standup )
        ///             goto SEARCHING
        ///         if( everybody has responded and approved )
        ///             goto LEADING
        ///         if( somebody hasn't responded but we're timing out )
        ///             goto SEARCHING
        ///
        case SQLiteNodeState::STANDINGUP: {
            SASSERTWARN(!_syncPeer);
            SASSERTWARN(!_leadPeer);
            SASSERTWARN(!_db.isPrepared());
            size_t numFullPeers = 0;
            size_t numLoggedInFullPeers = 0;
            size_t approveCount = 0;
            if (_isShuttingDown) {
                SINFO("Shutting down while standing up, setting state to SEARCHING");
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }

            for (auto peer : _peerList) {
                // Check this peer; if not logged in, tacit approval
                if (!peer->permaFollower) {
                    ++numFullPeers;
                    if (peer->loggedIn) {
                        // Connected and logged in.
                        numLoggedInFullPeers++;

                        // Has it responded yet?
                        if (peer->standupResponse == SQLitePeer::Response::NONE) {
                            // This peer hasn't yet responded. We do nothing with it in this case, maybe it will have responded by the next check.
                        } else if (peer->standupResponse == SQLitePeer::Response::DENY) {
                            // It responeded, but didn't approve -- abort
                            PHMMM("Refused our STANDUP, cancel and RE-SEARCH");
                            _changeState(SQLiteNodeState::SEARCHING);
                            return true; // Re-update
                        } else if (peer->standupResponse == SQLitePeer::Response::APPROVE) {
                            approveCount++;
                        }
                    }
                }
            }

            // If everyone's responded with approval and we form a majority, then finish standup.
            bool majorityConnected = numLoggedInFullPeers * 2 >= numFullPeers;
            bool quorumApproved = approveCount * 2 >= numFullPeers;
            if (majorityConnected && quorumApproved) {
                // Complete standup
                SINFO("Enough peers responded, going LEADING.");
                _changeState(SQLiteNodeState::LEADING);
                return true; // Re-update
            }

            // See if we're taking too long
            if (STimeNow() > _stateTimeout) {
                // Timed out
                SHMMM("Timed out waiting for STANDUP approval; re-SEARCHING.");
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }
            break;
        }

        /// - LEADING / STANDINGDOWN : These are the states where the magic
        ///     happens.  In both states, the node will execute distributed
        ///     transactions.  However, new transactions are only
        ///     started in the LEADING state (while existing transactions are
        ///     concluded in the STANDINGDOWN) state.  The logic for this state
        ///     is as follows:
        ///
        ///         broadcast TRANSACTION to subscribed followers for any transaction that a worker thread has
        ///             committed but that we haven't sent yet
        ///         if( we're LEADING )
        ///             if( there is another LEADER )         goto STANDINGDOWN
        ///             if( there is a higher priority peer ) goto STANDINGDOWN
        ///         if( we're standing down )
        ///             goto SEARCHING
        ///
        case SQLiteNodeState::LEADING:
        case SQLiteNodeState::STANDINGDOWN: {
            SASSERTWARN(!_syncPeer);
            SASSERTWARN(!_leadPeer);

            // NOTE: This block very carefully will not try and call _changeState() while holding SQLite::g_commitLock,
            // because that could cause a deadlock when called by an outside caller!

            // Send any transactions that worker threads have committed but that we haven't shipped yet.
            _sendOutstandingTransactions();

            // Check to see if we should stand down.
            if (_state == SQLiteNodeState::LEADING) {
                string standDownReason;
                if (_priority == 1) {
                    standDownReason = "Priority changed to 1, standing down.";
                } else if (_isShuttingDown) {
                    // Graceful shutdown. Set priority 1 and stand down so we'll re-connect to the new leader and finish
                    // up our commands.
                    standDownReason = "Shutting down, setting priority 1 and STANDINGDOWN.";
                    _priority = 1;
                } else {
                    // Loop across peers
                    for (auto peer : _peerList) {
                        // Check this peer
                        if (peer->state == SQLiteNodeState::LEADING) {
                            // Hm... somehow we're in a multi-leader scenario -- not good.
                            // Let's get out of this as soon as possible.
                            standDownReason = "Found another LEADER (" + peer->name + "), STANDINGDOWN to clean it up.";
                        } else if (peer->state == SQLiteNodeState::WAITING) {
                            // We have a WAITING peer; is it waiting to STANDUP?
                            if (peer->priority > _priority) {
                                // We've got a higher priority peer in the works; stand down so it can stand up.
                                standDownReason = "Found higher priority WAITING peer (" + peer->name
                                    + ") while LEADING, STANDINGDOWN";
                            } else if (peer->commitCount > _db.getCommitCount()) {
                                // It's got data that we don't, stand down so we can get it.
                                standDownReason = "Found WAITING peer (" + peer->name +
                                    ") with more data than us (we have " + SToStr(_db.getCommitCount()) +
                                    ", it has " + to_string(peer->commitCount) + ") while LEADING, STANDINGDOWN";
                            }
                        }
                    }
                }

                // Do we want to stand down, and can we?
                if (!standDownReason.empty()) {
                    SHMMM(standDownReason);
                    _changeState(SQLiteNodeState::STANDINGDOWN);
                    SINFO("Standing down: " << standDownReason);
                }
            }

            // At this point, we're no longer committing. We'll have returned false above, or we'll have completed any
            // outstanding transaction, we can complete standing down if that's what we're doing.
            if (_state == SQLiteNodeState::STANDINGDOWN) {
                // Standdown complete
                SINFO("STANDDOWN complete, SEARCHING");
                if (_isShuttingDown) {
                    for (const auto& peer : _peerList) {
                        peer->shutdownSocket();
                    }
                }
                _changeState(SQLiteNodeState::SEARCHING);

                // We're no longer waiting on responses from peers, we can re-update immediately and start becoming a
                // follower node instead.
                return true;
            }
            break;
        }

        /// - SUBSCRIBING: Wait for approval, then apply the leader's final batch before following.
        ///
        case SQLiteNodeState::SUBSCRIBING:
            if (_isShuttingDown) {
                _changeState(SQLiteNodeState::SEARCHING);
                return false;
            }
            SASSERTWARN(!_syncPeer);
            SASSERTWARN(_leadPeer);
            SASSERTWARN(!_db.isPrepared());
            if (_pendingSynchronization.has_value()) {
                return _updateSynchronization();
            }
            if (STimeNow() > _stateTimeout) {
                // Give up
                SHMMM("Timed out waiting for SUBSCRIPTION_APPROVED, reconnecting to leader and re-SEARCHING.");
                _reconnectPeer(_leadPeer);
                _leadPeer = nullptr;
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }
            break;

        /// - FOLLOWING: This is where the other half of the magic happens.  Most
        ///     nodes will (hopefully) spend 99.999% of their time in this state.
        ///     FOLLOWING nodes simply begin and commit transactions with the
        ///     following logic:
        ///
        ///         if( leader steps down or disconnects ) goto SEARCHING
        ///
        case SQLiteNodeState::FOLLOWING:
            SASSERTWARN(!_syncPeer);
            // If graceful shutdown requested, stop following once there is
            // nothing blocking shutdown.  We stop listening for new commands
            // immediately upon TERM.)
            if (_isShuttingDown && _isNothingBlockingShutdown()) {
                // Go searching so we stop following
                SINFO("Stopping FOLLOWING in order to gracefully shut down, SEARCHING.");
                _changeState(SQLiteNodeState::SEARCHING);
                return false; // Don't update
            }

            // If the leader stops leading (or standing down), we'll go SEARCHING, which allows us to look for a new
            // leader. We don't want to go searching before that, because we won't know when leader is done sending its
            // final transactions.
            SASSERT(_leadPeer);
            if (_leadPeer.load()->state != SQLiteNodeState::LEADING && _leadPeer.load()->state != SQLiteNodeState::STANDINGDOWN) {
                // Leader stepping down
                SHMMM("Leader stepping down.");
                _changeState(SQLiteNodeState::SEARCHING);
                return true; // Re-update
            }

            break;

        default:
            SERROR("Invalid state #" << stateName(_state));
    }

    // Don't update immediately
    return false;
}

void SQLiteNode::_updateCommandPortForReplicationLag()
{
    const auto* leader = _leadPeer.load();
    // Losing the leader leaves our lag unknown until we select a new leader or become one.
    if (!leader && _state != SQLiteNodeState::LEADING) {
        return;
    }
    const uint64_t leaderCount = leader ? leader->commitCount.load() : 0;
    const uint64_t localCount = _db.getCommitCount();
    const uint64_t lag = leaderCount > localCount ? leaderCount - localCount : 0;

    // Stop taking commands at roughly 30 seconds of lag and resume once we're within about 2 seconds.
    static const string blockReason = "COMMITS_LAGGING_BEHIND";
    if (lag >= 12'500 && !_blockedCommandPortForBeingBehind) {
        SINFO("Node is behind by " << lag << " commits, closing command port so it can catch up.");
        _server.blockCommandPort(blockReason);
        _blockedCommandPortForBeingBehind = true;
    } else if (lag < 1'000 && _blockedCommandPortForBeingBehind) {
        SINFO("Replication lag is " << lag << " commits, re-opening command port.");
        _server.unblockCommandPort(blockReason);
        _blockedCommandPortForBeingBehind = false;
    }
}

void SQLiteNode::_updateCommandPortForWALSize(uint64_t outstandingFramesToCheckpoint)
{
    const uint64_t maxOutstandingWALFrames = _maxOutstandingWALFrames.load();
    const string blockReason = "WAL_TOO_LARGE";
    if (maxOutstandingWALFrames && outstandingFramesToCheckpoint > maxOutstandingWALFrames && !_blockedCommandPortForWALSize) {
        SINFO("WAL has " << outstandingFramesToCheckpoint << " outstanding frames, closing command port until it is checkpointed below " << maxOutstandingWALFrames << " frames.");
        _server.blockCommandPort(blockReason);
        _blockedCommandPortForWALSize = true;
    } else if ((!maxOutstandingWALFrames || outstandingFramesToCheckpoint < maxOutstandingWALFrames) && _blockedCommandPortForWALSize) {
        SINFO("WAL command port block cleared with " << outstandingFramesToCheckpoint << " outstanding frames and a limit of " << maxOutstandingWALFrames << " frames, re-opening command port.");
        _server.unblockCommandPort(blockReason);
        _blockedCommandPortForWALSize = false;
    }
}

// Messages
// Here are the messages that can be received, and how a cluster node will respond to each based on its state:
void SQLiteNode::_onMESSAGE(SQLitePeer* peer, const SData& message)
{
    try {
        SASSERT(peer);
        SASSERTWARN(!message.empty());
        SDEBUG("Received sqlitenode message from peer " << peer->name << ": " << message.serialize());

        const uint64_t hashCommitID = message.isSet("HashCommitID") ? message.calcU64("HashCommitID") : message.calcU64("CommitCount");
        if (message.isSet("HashCommitID") && (hashCommitID > message.calcU64("CommitCount") ||
                                              (hashCommitID == 0) != message["Hash"].empty())) {
            STHROW("invalid HashCommitID");
        }

        // Once PING and PONG including `_addPeerHeaders` is universally deployed, we can move the checks that are currently
        // under the "Every other message" comment below above here.
        if (SIEquals(message.methodLine, "PING") || SIEquals(message.methodLine, "PONG")) {
            if (SIEquals(message.methodLine, "PING")) {
                SINFO("Received PING from peer '" << peer->name << "'. Sending PONG.");
                SData pong("PONG");
                pong["Timestamp"] = message["Timestamp"];
                peer->sendMessage(_addPeerHeaders(pong));
            } else {
                // Latency must be > 0 because we treat 0 as "not connected".
                peer->latency = max(STimeNow() - message.calc64("Timestamp"), 1ul);
                SINFO("Received PONG from peer '" << peer->name << "' (" << peer->latency / 1000 << "ms latency)");
            }

            // If the peer has a CommitCount, and is not forked from us (in which case its commits are not usable),
            // update the commit count. This assists with being able to choose synchronization peers.
            // The check for the presence of commit count can be removed once PING and PONG broadcasting this is universally deployed.
            uint64_t newCommitCount = message.calcU64("CommitCount");
            if (!peer->forked && newCommitCount && newCommitCount > peer->commitCount) {
                peer->setCommit(newCommitCount, message["Hash"], hashCommitID);
            }

            return;
        }

        // We ignore everything except PING and PONG from forked nodes, so we can return here in that case.
        if (peer->forked) {
            PINFO("Received message " << message.methodLine << " from forked peer, ignoring.");
            return;
        }

        // Every other message broadcasts the current state of the node
        if (!message.isSet("CommitCount")) {
            STHROW("missing CommitCount");
        }
        if (!message.isSet("Hash")) {
            STHROW("missing Hash");
        }
        if (message.isSet("commandAddress")) {
            peer->commandAddress = message["commandAddress"];
        }
        peer->setCommit(message.calcU64("CommitCount"), message["Hash"], hashCommitID);
        if (peer == _leadPeer) {
            _updateCommandPortForReplicationLag();
        }

        // Classify and process the message
        if (SIEquals(message.methodLine, "LOGIN")) {
            // LOGIN: This is the first message sent to and received from a new peer. It communicates the current state of
            // the peer (hash and commit count), as well as the peer's priority. Peers can connect in any state, so this
            // message can be sent and received in any state.
            if (peer->loggedIn) {
                STHROW("already logged in");
            }
            if (!message.isSet("Priority")) {
                STHROW("missing Priority");
            }
            if (!message.isSet("State")) {
                STHROW("missing State");
            }
            if (!message.isSet("Version")) {
                STHROW("missing Version");
            }

            // It's an error to have two peers configured with the same priority, except 0 and -1
            // Priority -1 is the special case "we are starting up and haven't set priority yet"
            // Priority 0 is the special case permafollower priority
            // Priority 1 is the special case "We're shutting down and shouldn't be leading"
            // It's probably possible to collapse the `0` and `1` cases into one, but that requires a careful review
            // of where each is used and how they interact and if that conflicts with any other priority checks.
            if (_priority != -1 && _priority != 0 && _priority != 1) {
                if (message.calc("Priority") == _priority) {
                    SWARN("Peer has indicated it has same priority as me (" << _priority << ")! Reconnecting.");
                    _reconnectPeer(peer);
                    return;
                }
            }
            peer->priority = message.calc("Priority");
            peer->version = message["Version"];
            peer->state = stateFromName(message["State"]);
            peer->permaFollower = peer->priority == 0;
            _updatePeerCommandPortBlocked(peer, message);

            // Is it on the same version as us?
            if (!_haveSeenPeerOnSameVersion && peer->version.load() == _version) {
                _haveSeenPeerOnSameVersion = true;
                if (_haveBeenWAITING) {
                    _priority = _configuredPriority.load();
                    _reconnectAll();
                }
            }

            uint64_t peerCommitCount;
            uint64_t peerHashCommitID;
            string peerCommitHash;
            bool hashesMatch = true;
            peer->getCommit(peerCommitCount, peerCommitHash, peerHashCommitID);
            if (peerCommitCount && peerCommitCount <= getCommitCount()) {
                uint64_t myHashCommitID;
                string hash;
                _db.getLastNonBlankCommit(peerCommitCount, myHashCommitID, hash);
                hashesMatch = (peerHashCommitID == myHashCommitID && peerCommitHash == hash);
            }

            if (hashesMatch) {
                PINFO("Peer logged in at '" << message["State"] << "', priority #" << message["Priority"] << " commit #"
                      << message["CommitCount"] << " (" << message["Hash"] << ")");
                peer->loggedIn = true;
            } else {
                PINFO("Peer is forked, marking as bad, will ignore.");

                // Send it a message before we mark it as forked, as we'll refuse afterward.
                SData forked("FORKED");
                _sendToPeer(peer, forked);

                // And mark it dead until it reconnects.
                peer->forked = true;
                _dieIfForkedFromCluster();
            }

            // If the peer is already standing up, go ahead and approve or deny immediately.
            if (peer->state == SQLiteNodeState::STANDINGUP) {
                _sendStandupResponse(peer, message);
            }

            // Let the server know that a peer has logged in.
            _server.onNodeLogin(peer);
        } else if (!peer->loggedIn) {
            STHROW("not logged in");
        } else if (SIEquals(message.methodLine, "STATE")) {
            // STATE: Broadcast to all peers whenever a node's state changes. Also sent whenever a node commits a new query
            // (and thus has a new commit count and hash). A peer can react or respond to a peer's state change as follows:
            if (!message.isSet("State")) {
                STHROW("missing State");
            }
            if (!message.isSet("Priority")) {
                STHROW("missing Priority");
            }
            const SQLiteNodeState from = peer->state;
            peer->priority = message.calc("Priority");
            peer->permaFollower = peer->priority == 0;
            peer->state = stateFromName(message["State"]);
            _updatePeerCommandPortBlocked(peer, message);
            const SQLiteNodeState to = peer->state;
            if (from == to) {
                // No state change, just new commits?
                PINFO("Peer received new commit in state '" << stateName(from) << "', commit #" << message["CommitCount"] << " ("
                      << message["Hash"] << ")");
            } else {
                // State changed -- first see if it's doing anything unusual
                PINFO("Peer switched from '" << stateName(from) << "' to '" << stateName(to) << "' commit #" << message["CommitCount"]
                      << " (" << message["Hash"] << ")");
                if (from == SQLiteNodeState::UNKNOWN) {
                    PWARN("Peer coming from unrecognized state '" << stateName(from) << "'");
                }
                if (to == SQLiteNodeState::UNKNOWN) {
                    PWARN("Peer going to unrecognized state '" << stateName(to) << "'");
                }

                // Make sure transition states are an approved pair
                bool okTransition = false;
                switch (from) {
                    case SQLiteNodeState::UNKNOWN:
                        break;

                    case SQLiteNodeState::SEARCHING:
                        okTransition = (to == SQLiteNodeState::SYNCHRONIZING || to == SQLiteNodeState::WAITING || to == SQLiteNodeState::LEADING);
                        break;

                    case SQLiteNodeState::SYNCHRONIZING:
                        okTransition = (to == SQLiteNodeState::SEARCHING || to == SQLiteNodeState::WAITING);
                        break;

                    case SQLiteNodeState::WAITING:
                        okTransition = (to == SQLiteNodeState::SEARCHING || to == SQLiteNodeState::STANDINGUP || to == SQLiteNodeState::SUBSCRIBING);
                        break;

                    case SQLiteNodeState::STANDINGUP:
                        okTransition = (to == SQLiteNodeState::SEARCHING || to == SQLiteNodeState::LEADING);
                        break;

                    case SQLiteNodeState::LEADING:
                        okTransition = (to == SQLiteNodeState::SEARCHING || to == SQLiteNodeState::STANDINGDOWN);
                        break;

                    case SQLiteNodeState::STANDINGDOWN:
                        okTransition = (to == SQLiteNodeState::SEARCHING);
                        break;

                    case SQLiteNodeState::SUBSCRIBING:
                        okTransition = (to == SQLiteNodeState::SEARCHING || to == SQLiteNodeState::FOLLOWING);
                        break;

                    case SQLiteNodeState::FOLLOWING:
                        okTransition = (to == SQLiteNodeState::SEARCHING);
                        break;
                }
                if (!okTransition) {
                    PWARN("Peer making invalid transition from '" << stateName(from) << "' to '" << stateName(to) << "'");
                }

                // Next, should we do something about it?
                if (to == SQLiteNodeState::SEARCHING) {
                    // SEARCHING: If anything ever goes wrong, a node reverts to the SEARCHING state. Thus if we see a peer
                    // go SEARCHING, we reset its accumulated state.  Specifically, we mark it is no longer being
                    // "subscribed".
                    peer->subscribed = false;
                    _pendingSubscriptions.erase(peer);
                    if (_state == SQLiteNodeState::SUBSCRIBING && peer == _leadPeer) {
                        _onLeaderLoss();
                    }
                } else if (to == SQLiteNodeState::STANDINGUP) {
                    _sendStandupResponse(peer, message);
                }
            }
        } else if (SIEquals(message.methodLine, "STANDUP_RESPONSE")) {
            // STANDUP_RESPONSE: Sent in response to the STATE message generated when a node enters the STANDINGUP state.
            // Contains a header "Response" with either the value "approve" or "deny".  This response is stored within the
            // peer for testing in the update loop.
            if (_state == SQLiteNodeState::STANDINGUP) {
                if (message.calc("StateChangeCount") != _stateChangeCount) {
                    SHMMM("Received STANDUP_RESPONSE for old standup attempt (" << message.calc("StateChangeCount") << "), ignoring.");
                    return;
                }
                if (!message.isSet("Response")) {
                    STHROW("missing Response");
                }
                if (peer->standupResponse != SQLitePeer::Response::NONE) {
                    PWARN("Already received standup response '" << peer->standupResponse << "', now receiving '"
                          << message["Response"] << "', odd -- multiple leaders competing?");
                }
                if (SIEquals(message["Response"], "approve")) {
                    PINFO("Received standup approval");
                    peer->standupResponse = SQLitePeer::Response::APPROVE;
                } else {
                    PHMMM("Received standup denial: reason='" << message["Reason"] << "'");
                    peer->standupResponse = SQLitePeer::Response::DENY;
                }
            } else {
                SINFO("Got STANDUP_RESPONSE but not STANDINGUP. Probably a late message, ignoring.");
            }
        } else if (SIEquals(message.methodLine, "SYNCHRONIZE")) {
            if (_isShuttingDown) {
                // This will cause the remote peer to reconnect (it will not necessarily give a fantastic error message for this), and choose a different sync peer.
                // This prevents us have having leftover synchronization responses in progress as we shut down.
                SINFO("Asked to help SYNCHRONIZE but shutting down.");
                SData response("SYNCHRONIZE_RESPONSE");
                response["ShuttingDown"] = "true";
                _sendToPeer(peer, response);
            } else {
                _pendingSynchronizeResponses++;
                static atomic<size_t> synchronizeCount(0);
                thread([message, peer, currentSynchronizeCount = synchronizeCount++, this] () {
                    SInitialize("synchronize" + to_string(currentSynchronizeCount));
                    SData response("SYNCHRONIZE_RESPONSE");
                    SQLiteScopedHandle dbScope(*_dbPool, _dbPool->getIndex());
                    SQLite& db = dbScope.db();
                    try {
                        _queueSynchronize(this, peer, db, response, false);

                        _sendToPeer(peer, response);
                    } catch (const SException& e) {
                        // This is the same handling as at the bottom of _onMESSAGE.
                        SWARN("Error processing message, reconnecting", {
                            {"peer", peer ? peer->name : "unknown"},
                            {"message", !message.empty()? message.methodLine : ""},
                            {"reason", e.what()}
                        });
                        SData reconnect("RECONNECT");
                        reconnect["Reason"] = e.what();
                        _sendToPeer(peer, reconnect);
                        peer->shutdownSocket();
                    }

                    _pendingSynchronizeResponses--;
                }).detach();
            }
        } else if (SIEquals(message.methodLine, "SYNCHRONIZE_RESPONSE")) {
            if (_state != SQLiteNodeState::SYNCHRONIZING) {
                STHROW("not synchronizing");
            }
            if (message.isSet("hashMismatchValue") || message.isSet("hashMismatchNumber")) {
                uint64_t commitNum = SToUInt64(message["hashMismatchNumber"]);
                string hash;
                _db.getCommit(commitNum, nullptr, &hash);
                peer->forked = true;

                SALERT("Hash mismatch. Peer " << peer->name << " and I have forked at commit " << message["hashMismatchNumber"]
                       << ". I am " << stateName(_state) << " and have hash " << hash << " for that commit. Peer has hash "
                       << message["hashMismatchValue"] << "." << _getLostQuorumLogMessage());

                _dieIfForkedFromCluster();
                STHROW("Hash mismatch");
            }
            if (!_syncPeer) {
                STHROW("too late, gave up on you");
            }
            if (peer != _syncPeer) {
                STHROW("sync peer mismatch");
            }
            PINFO("Beginning synchronization");
            _recvSynchronize(peer, message);
        } else if (SIEquals(message.methodLine, "SUBSCRIBE")) {
            // Register a fixed boundary on the same thread that broadcasts live commits. IDs through the
            // boundary come only from history; later broadcasts are buffered until approval is queued.
            if (_state != SQLiteNodeState::LEADING) {
                STHROW("not leading");
            }
            if (peer->subscribed || _pendingSubscriptions.contains(peer)) {
                STHROW("already subscribing or subscribed");
            }
            const uint64_t from = message.calcU64("CommitCount");
            if (from > _db.getCommitCount()) {
                STHROW("you have more data than me");
            }
            PendingSubscription subscription{{from, hashCommitID, message["Hash"]}, max(from, _highestBroadcastID), STimeNow() + RECV_TIMEOUT, {}};
            if (_db.getCommitCount() >= subscription.through) {
                _finishSubscription(peer, subscription);
            } else {
                _pendingSubscriptions.emplace(peer, move(subscription));
            }
        } else if (SIEquals(message.methodLine, "SUBSCRIPTION_APPROVED")) {
            if (_state != SQLiteNodeState::SUBSCRIBING) {
                STHROW("not subscribing");
            }
            if (_leadPeer != peer) {
                STHROW("not subscribing to you");
            }
            SINFO("Received SUBSCRIPTION_APPROVED, final synchronization.");
            _recvSynchronize(peer, message);
        } else if (SIEquals(message.methodLine, "TRANSACTION")) {
            // The leader starts streaming as soon as it sends approval, even in the same socket read.
            const bool applyingApproval = _state == SQLiteNodeState::SUBSCRIBING && _pendingSynchronization.has_value();
            if (_state != SQLiteNodeState::FOLLOWING && !applyingApproval) {
                SINFO("Ignoring " << message.methodLine << " in state " << stateName(_state));
                return;
            }

            // Transactions from a previous leader may still arrive after we switch leaders.
            // Only our selected leader may extend our transaction history.
            if (peer != _leadPeer) {
                PINFO("Ignoring transaction from non-leader");
                return;
            }

            _enqueueReplication(peer, message);
        } else if (SIEquals(message.methodLine, "RECONNECT") && (peer == _syncPeer || (_state == SQLiteNodeState::SUBSCRIBING && peer == _leadPeer))) {
            _onPeerError(peer, message["Reason"] == SOCKET_ERROR_REASON);
        } else if (SIEquals(message.methodLine, "FOLLOWER_STATUS")) {
            // This tells the leader how much data a follower has, and nothing else that we act on. The work is already
            // done: every message carries CommitCount and Hash, and the code above recorded them with
            // `peer->setCommit()`. This branch exists only so the message isn't logged as unrecognized. Deliberately no
            // validation: throwing would cost us the peer connection for a message we're about to ignore either way.
        } else if (SIEquals(message.methodLine, "FORKED")) {
            PINFO("Peer said we're forked, believing them.");
            _markPeerForked(peer);
        } else {
            auto handler = _messageHandlers.find(SToUpper(message.methodLine));
            if (handler != _messageHandlers.end()) {
                handler->second(message);
            } else {
                PINFO("unrecognized message: " + message.methodLine);
            }
        }
    } catch (const exception& e) {
        SWARN("Error processing message, reconnecting", {
            {"peer", peer ? peer->name : "unknown"},
            {"message", !message.empty() ? message.methodLine : ""},
            {"reason", e.what()}
        });
        SData reconnect("RECONNECT");
        reconnect["Reason"] = e.what();
        _sendToPeer(peer, reconnect);
        _onPeerError(peer);
    }
}

void SQLiteNode::_onPeerError(SQLitePeer* peer, bool socketError)
{
    // Invalidate the session before update() can finish it, even if the socket hasn't closed yet.
    const bool subscribingToPeer = _state == SQLiteNodeState::SUBSCRIBING && peer == _leadPeer;
    if (peer == _syncPeer || subscribingToPeer) {
        _reconnectPeer(peer);
        if (subscribingToPeer && socketError) {
            _onLeaderLoss();
        } else {
            _changeState(SQLiteNodeState::SEARCHING);
        }
        return;
    }
    peer->shutdownSocket();
}

void SQLiteNode::_markPeerForked(SQLitePeer* peer)
{
    peer->forked = true;
    _dieIfForkedFromCluster();
    if (peer == _leadPeer) {
        _leadPeer = nullptr;
        _changeState(SQLiteNodeState::SEARCHING);
    }
    if (peer == _syncPeer) {
        _syncPeer = nullptr;
        if (_state == SQLiteNodeState::SYNCHRONIZING) {
            _changeState(SQLiteNodeState::SEARCHING);
        }
    }
}

void SQLiteNode::_onConnect(SQLitePeer* peer)
{
    SASSERT(peer);
    SASSERTWARN(!peer->loggedIn);
    SData login("LOGIN");
    login["Name"] = _name;
    login["Priority"] = to_string(_priority);
    login["State"] = stateName(_state);
    login["Version"] = _version;
    login["Permafollower"] = _configuredPriority ? "false" : "true";
    login["CommandPortBlocked"] = _server.isCommandPortBlocked() ? "true" : "false";
    PINFO("Sending " << login.serialize());

    // NOTE: the following call adds CommitCount, Hash, and commandAddress fields.
    _sendToPeer(peer, login);
}

void SQLiteNode::_onLeaderLoss()
{
    _leadPeer = nullptr;
    {
        // There's no transition to FOLLOWING to protect. Let the bounded drain include live
        // transactions too, since the leader may have sent its last commits only to us.
        lock_guard lock(_replicateMutex);
        _pendingSynchronization.reset();
    }
    _changeState(SQLiteNodeState::SEARCHING);
}

// --------------------------------------------------------------------------
// On Peer Disconnections
// --------------------------------------------------------------------------
// Whenever a peer disconnects, the following checks are made to verify no
// internal consistency has been lost:  (Technically these checks need only be
// made in certain states, but we'll check them in all states just to be sure.)
void SQLiteNode::_onDisconnect(SQLitePeer* peer)
{
    SASSERT(peer);
    _pendingSubscriptions.erase(peer);

    /// - Verify we didn't just lose contact with our leader.  This should
    ///   only be possible if we're SUBSCRIBING or FOLLOWING.  If we did lose our
    ///   leader, go SEARCHING.
    ///
    if (peer == _leadPeer) {
        // We've lost our leader: re-SEARCH
        PWARN("Lost our LEADER, re-SEARCHING.");
        SASSERTWARN(_state == SQLiteNodeState::SUBSCRIBING || _state == SQLiteNodeState::FOLLOWING);
        _onLeaderLoss();
    }

    /// - Verify we didn't just lose contact with the peer we're synchronizing
    ///   with.  This should only be possible if we're SYNCHRONIZING.  If we did
    ///   lose our sync peer, give up and go back to SEARCHING.
    ///
    if (peer == _syncPeer) {
        // Synchronization failed
        PHMMM("Lost our synchronization peer, re-SEARCHING.");
        SASSERTWARN(_state == SQLiteNodeState::SYNCHRONIZING);
        _syncPeer = nullptr;
        _changeState(SQLiteNodeState::SEARCHING);
    }

    // If we're leader, but we've lost quorum, we can't commit anything, nor can worker threads. We need to drop out of
    // a state that implies we can perform commits, and cancel any outstanding commits.
    if (_state == SQLiteNodeState::LEADING || _state == SQLiteNodeState::STANDINGUP || _state == SQLiteNodeState::STANDINGDOWN) {
        int numFullPeers = 0;
        int numLoggedInFullPeers = 0;
        for (auto otherPeer : _peerList) {
            // Skip the current peer, it no longer counts.
            if (otherPeer == peer) {
                continue;
            }
            // Make sure we're a full peer
            if (!otherPeer->permaFollower) {
                // Verify we're logged in
                ++numFullPeers;
                if (otherPeer->loggedIn) {
                    // Verify we're still fresh
                    ++numLoggedInFullPeers;
                }
            }
        }

        // If we've fallen below the minimum amount of peers required to control the database, we need to stop
        // committing things.
        if (numLoggedInFullPeers * 2 < numFullPeers) {
            // This works for workers, as they block on the state mutex to finish commits, so they've either already
            // completed, or they won't be able to until after this changes, and then they'll see the wrong state.
            //
            // It works for the sync thread as well, as there's handling in _changeState to rollback a commit when
            // dropping out of leading or standing down (and there can't be commits in progress in other states).
            SWARN("[clustersync] We were " << stateName(_state) << " but lost quorum (Disconnected from " << peer->name << "). Going to SEARCHING.");

            // Store the time at which this happened for diagnostic purposes.
            _lastLostQuorum = STimeNow();
            for (const auto* p : _peerList) {
                SINFO("[clustersync] Peer " << p->name << " logged in? " << (p->loggedIn ? "TRUE" : "FALSE") << (p->permaFollower ? " (permaFollower)" : ""));
            }
            _changeState(SQLiteNodeState::SEARCHING);
        }
    }
}

SData SQLiteNode::_addPeerHeaders(SData message)
{
    const auto commit = _db.getCommitState();
    if (!message.isSet("CommitCount")) {
        message["CommitCount"] = SToStr(commit.commitCount);
    }
    if (!message.isSet("HashCommitID")) {
        message["HashCommitID"] = SToStr(commit.hashCommitID);
    }
    if (!message.isSet("Hash")) {
        message["Hash"] = commit.hash;
    }
    message["commandAddress"] = _commandAddress;
    return message;
}

void SQLiteNode::_sendSTATE()
{
    const bool commandPortBlocked = _server.isCommandPortBlocked();
    SData state("STATE");
    state["StateChangeCount"] = to_string(_stateChangeCount);
    state["State"] = stateName(_state);
    state["Priority"] = SToStr(_priority);
    state["CommandPortBlocked"] = commandPortBlocked ? "true" : "false";
    _sendToAllPeers(state);
    _lastSentCommandPortBlocked = commandPortBlocked;
}

void SQLiteNode::_updatePeerCommandPortBlocked(SQLitePeer* peer, const SData& message)
{
    // Peers on older versions don't send this, in which case we leave it as not blocked.
    if (message.isSet("CommandPortBlocked")) {
        peer->commandPortBlocked = message.test("CommandPortBlocked");
    }
}

void SQLiteNode::_sendToPeer(SQLitePeer* peer, const SData& message)
{
    // We can treat this whole function as atomic and thread-safe as it sends data to a peer with it's own atomic
    // `sendMessage` and the peer itself (assuming it's something from _peerList, which, if not, don't do that) is
    // const and will exist without changing until destruction.
    if (peer->forked) {
        PINFO("Skipping message " << message.methodLine << " to forked peer.");
        return;
    }
    peer->sendMessage(_addPeerHeaders(message));
}

void SQLiteNode::registerMessageHandler(const string& messageName, MessageHandler handler)
{
    unique_lock<decltype(_stateMutex)> lock(_stateMutex);
    _messageHandlers[SToUpper(messageName)] = move(handler);
}

void SQLiteNode::sendMessageToPeer(SQLitePeer* peer, const SData& message)
{
    SASSERT(isSyncThread);
    _sendToPeer(peer, message);
}

void SQLiteNode::_sendToAllPeers(const SData& message)
{
    const SData messageWithHeaders = _addPeerHeaders(message);

    // Loop across all connected peers and send the message. _peerList is const so this is thread-safe.
    for (auto peer : _peerList) {
        if (peer->forked) {
            PINFO("Skipping message " << message.methodLine << " to forked peer.");
            continue;
        }
        peer->sendMessage(messageWithHeaders);
    }
}

void SQLiteNode::_changeState(SQLiteNodeState newState)
{
    if (newState != _state) {
        if (_state == SQLiteNodeState::LEADING) {
            for (const auto& [peer, pending] : _pendingSubscriptions) {
                _reconnectPeer(peer);
            }
            _pendingSubscriptions.clear();
        }
        // First, we notify all plugins about the state change
        _server.notifyStateChangeToPlugins(pluginDB.db(), newState);

        // No application thread may survive a role change or continue a failed synchronization session.
        const bool stopReplication = _state == SQLiteNodeState::FOLLOWING || _state == SQLiteNodeState::SYNCHRONIZING ||
            (_state == SQLiteNodeState::SUBSCRIBING && newState != SQLiteNodeState::FOLLOWING);
        if (stopReplication) {
            _stopReplication();
            _syncPeer = nullptr;
        }
        if (_state == SQLiteNodeState::FOLLOWING) {
            // We have no leader anymore.
            _leadPeer = nullptr;
        }

        // Depending on the state, set a timeout
        SINFO("Switching from '" << stateName(_state) << "' to '" << stateName(newState) << "'");
        uint64_t timeout = 0;
        if (newState == SQLiteNodeState::STANDINGUP) {
            // If two nodes try to stand up simultaneously, they can get in a conflicted state where they're waiting
            // for the other to respond, but neither sends a response. We want a short timeout on this state.
            // TODO: Maybe it would be better to re-send the message indicating we're standing up when we see someone
            // hasn't responded.
            timeout = STIME_US_PER_S * 5 + SRandom::rand64() % STIME_US_PER_S * 5;
        } else if (newState == SQLiteNodeState::SEARCHING || newState == SQLiteNodeState::SUBSCRIBING || newState == SQLiteNodeState::SYNCHRONIZING) {
            timeout = RECV_TIMEOUT + SRandom::rand64() % STIME_US_PER_S * 5;
        } else {
            timeout = 0;
        }
        SDEBUG("Setting state timeout of " << timeout / 1000 << "ms");
        _stateTimeout = STimeNow() + timeout;

        // Additional logic for some old states
        if (SWITHIN(SQLiteNodeState::LEADING, _state, SQLiteNodeState::STANDINGDOWN) && !SWITHIN(SQLiteNodeState::LEADING, newState, SQLiteNodeState::STANDINGDOWN)) {
            // Turn off commits. This prevents late commits coming in right after we call `_sendOutstandingTransactions`
            // below, which otherwise could get committed on leader and not replicated to followers.
            _db.setCommitEnabled(false);

            // We send any unsent transactions here before we finish switching states, we need to make sure these are
            // all sent to the new leader before we complete the transition.
            _sendOutstandingTransactions();

            // If we are not leading, then peers cannot be subscribed to us.
            for (auto& peer : _peerList) {
                peer->subscribed = false;
            }
        }

        // Clear some state if we can
        if (newState < SQLiteNodeState::SUBSCRIBING) {
            // We're no longer SUBSCRIBING or FOLLOWING, so we have no leader
            _leadPeer = nullptr;
        }

        // Re-enable commits if they were disabled during a previous stand-down.
        if (newState != SQLiteNodeState::SEARCHING) {
            _db.setCommitEnabled(true);
        }

        // If we're going searching and have forked from at least 1 peer, sleep for a second. This is intended to prevent thousands of lines of log spam when this happens in an infinite
        // loop. It's entirely possible that we do this for valid reasons - it may be the peer that has the bad database and not us, and there are plenty of other reasons we could switch to
        // SEARCHING, but in those cases, we just wait an extra second before trying again.
        bool forkedPeers = false;
        for (const auto p : _peerList) {
            forkedPeers = forkedPeers || p->forked;
        }
        if (newState == SQLiteNodeState::SEARCHING && forkedPeers) {
            SWARN("Going searching while forked peers present, sleeping 1 second." << _getLostQuorumLogMessage());
            sleep(1);
        }

        // Additional logic for some new states
        if (newState == SQLiteNodeState::LEADING) {
            // Seed our last sent transaction.
            {
                // Clear these.
                _db.popCommittedTransactions();
                _highestBroadcastID = _db.getCommitCount();
            }
        } else if (newState == SQLiteNodeState::WAITING) {
            if (!_haveBeenWAITING) {
                _haveBeenWAITING = true;
                if (_haveSeenPeerOnSameVersion) {
                    _priority = _configuredPriority.load();
                    _reconnectAll();
                }
            }
        }

        // IMPORTANT: Don't return early or throw from this method after here.
        // Note: _stateMutex is already locked here (by update, _replicate, or postPoll).
        _db.exclusiveLockDB();

        try {
            if (stopReplication || _state == SQLiteNodeState::STANDINGDOWN ||
                (_state == SQLiteNodeState::LEADING && newState != SQLiteNodeState::STANDINGDOWN)) {
                // Removing discontiguous journal entries requires follower mode.
                // It also requires that no other writers exist,but this is enforced by exclusiveLockDB above.
                _db.setHCTreeFollowerMode(true);
                _db.rollbackHCTreeJournal();
            }
            if (newState == SQLiteNodeState::LEADING) {
                _db.prepareHCTreeLeadership();
            }
            // Keep STANDINGDOWN in leader mode until all of its commits have finished.
            if (newState != SQLiteNodeState::STANDINGDOWN) {
                _db.setHCTreeFollowerMode(newState != SQLiteNodeState::LEADING);
            }

            // Send to everyone we're connected to, whether or not
            // we're "LoggedIn" (else we might change state after sending LOGIN,
            // but before we receive theirs, and they'll miss it).
            // Broadcast the new state
            _state = newState;
            ++_stateChangeCount;
            _sendSTATE();
        } catch (...) {
            _db.exclusiveUnlockDB();
            throw;
        }

        _db.exclusiveUnlockDB();
    }
}

void SQLiteNode::_queueSynchronize(const SQLiteNode* const node, SQLitePeer* peer, SQLite& db, SData& response, bool sendAll, uint64_t timeoutAfterUS,
                                   const PendingSubscription* subscription)
{
    // We need this to check the state of the node, and we also need `name` to make the logging macros work in a static
    // function. However, if you pass a null pointer here, we can't set these, so we'll fail. We also can't log that,
    // so we are just going to rely on the signal handling for sigsegv to log that for you. Don't do that.
    auto _state = node->_state.load();
    auto _name = node->_name;

    uint64_t peerCommitCount = 0;
    uint64_t peerHashCommitID = 0;
    string peerHash;
    if (subscription) {
        peerCommitCount = subscription->from.commitCount;
        peerHash = subscription->from.hash;
        peerHashCommitID = subscription->from.hashCommitID;
    } else {
        peer->getCommit(peerCommitCount, peerHash, peerHashCommitID);
    }
    if (peerCommitCount > db.getCommitCount()) {
        STHROW("you have more data than me");
    }
    if (peerCommitCount) {
        // It has some data -- do we agree on what we share?
        uint64_t myHashCommitID;
        string myHash;
        db.getLastNonBlankCommit(peerCommitCount, myHashCommitID, myHash);
        if (peerHashCommitID && !myHashCommitID && !db.getCommit(peerHashCommitID)) {
            PWARN("Error getting nonblank commit for peer's commit: " << peerCommitCount << ", my commit count is: " << db.getCommitCount());
            STHROW("error getting hash");
        } else if (myHashCommitID != peerHashCommitID || myHash != peerHash) {
            SALERT("Hash mismatch. Peer " << peer->name << " and I have forked at commit " << peerCommitCount << ". I am " << stateName(_state)
                   << " and have hash " << myHash << " for that commit. Peer has hash " << peerHash << ".");

            // Instead of reconnecting, we tell the peer that we don't match. It's up to the peer to reconnect.
            response["hashMismatchValue"] = myHash;
            response["hashMismatchNumber"] = to_string(myHashCommitID ? myHashCommitID : peerHashCommitID);

            return;
        }
        PINFO("Latest commit hash matches our records, beginning synchronization.");
    } else {
        PINFO("Peer has no commits, beginning synchronization.");
    }

    // We agree on what we share, do we need to give it more?
    SQResult result;

    const uint64_t targetCommit = subscription ? subscription->through : db.getCommitCount();
    if (peerCommitCount == targetCommit) {
        // Already synchronized; nothing to send
        PINFO("Peer is already synchronized");
        response["NumCommits"] = "0";
    } else {
        // Figure out how much to send it
        uint64_t fromIndex = peerCommitCount + 1;
        uint64_t toIndex = targetCommit;
        if (sendAll) {
            SINFO("Sending all commits with synchronize message, from " << fromIndex << " to " << toIndex);
        } else {
            static const uint64_t syncBatchSize = 8 * PARALLEL_REPLICATION_THREADS;
            toIndex = min(targetCommit, peerCommitCount + syncBatchSize);
        }
        int resultCode = db.getCompressedCommits(fromIndex, toIndex, result, timeoutAfterUS);
        if (resultCode) {
            if (resultCode == SQLITE_INTERRUPT) {
                STHROW("synchronization query timeout");
            } else {
                STHROW("error getting commits");
            }
        }

        if ((uint64_t) result.size() != toIndex - fromIndex + 1) {
            STHROW("mismatched commit count");
        }

        // Wrap everything into one huge message
        PINFO("Synchronizing commits from " << peerCommitCount + 1 << "-" << targetCommit);
        response["NumCommits"] = SToStr(result.size());
        for (size_t c = 0; c < result.size(); ++c) {
            // Queue the result
            const auto& row = result[c];
            SASSERT(row.size() == 3);
            SData commit("COMMIT");
            commit["CommitIndex"] = SToStr(peerCommitCount + c + 1);
            commit["Snapshot"] = row["snapshot"];
            commit["Hash"] = row["hash"];
            commit.content = row["query"];
            response.content += commit.serialize();
        }
    }
}

string SQLiteNode::_getTransactionGUID(const string& hash)
{
    if (hash.empty()) {
        return "";
    }
    if (hash.size() != 73 || hash[32] != ':') {
        STHROW("Invalid GUID transaction hash format");
    }
    return hash.substr(0, 32);
}

void SQLiteNode::_recvSynchronize(SQLitePeer* peer, const SData& message)
{
    if (_pendingSynchronization.has_value()) {
        STHROW("already applying a synchronization batch");
    }
    if (message.isSet("ShuttingDown")) {
        STHROW("Sync peer is shutting down");
    }
    if (!message.isSet("NumCommits")) {
        STHROW("missing NumCommits");
    }

    // Validate the whole ordered batch before giving any of its commits to application workers.
    const string& count = message["NumCommits"];
    int commitsRemaining = 0;
    const auto parsed = from_chars(count.data(), count.data() + count.size(), commitsRemaining);
    if (parsed.ec != errc() || parsed.ptr != count.data() + count.size() || commitsRemaining < 0 ||
        message.content.size() > static_cast<size_t>(numeric_limits<int>::max())) {
        STHROW("invalid NumCommits");
    }
    vector<SData> transactions;
    SQLite::CommitID expectedID = _db.getCommitCount() + 1;
    SData commit;
    const char* content = message.content.c_str();
    int messageSize = 0;
    int remaining = static_cast<int>(message.content.size());
    while ((messageSize = commit.deserialize(content, remaining))) {
        content += messageSize;
        remaining -= messageSize;
        if (!SIEquals(commit.methodLine, "COMMIT")) {
            STHROW("expecting COMMIT");
        }
        if (!commit.isSet("CommitIndex")) {
            STHROW("missing CommitIndex");
        }
        if (commit.calc64("CommitIndex") < 0) {
            STHROW("invalid CommitIndex");
        }
        if (!commit.isSet("Hash")) {
            STHROW("missing Hash");
        }
        if (commit["Hash"].empty() && !commit.content.empty()) {
            STHROW("blank journal entry has a nonblank query");
        }
        SData transaction("TRANSACTION");
        transaction["ID"] = commit["CommitIndex"];
        transaction["NewHash"] = commit["Hash"];
        if (commit.isSet("Snapshot")) {
            transaction["Snapshot"] = commit["Snapshot"];
        }
        transaction.content = move(commit.content);
        if (_getReplicationInfo(transaction).commitID != expectedID++) {
            STHROW("commit index mismatch");
        }
        transactions.push_back(move(transaction));
        --commitsRemaining;
    }

    // Did we get all our commits?
    if (commitsRemaining || remaining) {
        STHROW("commits remaining at end");
    }
    {
        // Other messages can advance the peer's advertised count while we replay this response.
        lock_guard lock(_replicateMutex);
        _pendingSynchronization = PendingSynchronization{expectedID - 1, message.calcU64("CommitCount")};
    }
    for (auto& transaction : transactions) {
        _enqueueReplication(peer, move(transaction));
    }
}

bool SQLiteNode::_updateSynchronization()
{
    const auto batch = _pendingSynchronization.value();
    const bool subscribing = _state == SQLiteNodeState::SUBSCRIBING;
    {
        unique_lock lock(_replicateMutex);
        if (_replicateAbort) {
            SWARN("Synchronization failed: " << _replicationError);
            lock.unlock();
            _onPeerError(subscribing ? _leadPeer.load() : _syncPeer);
            return true;
        }
        // A worker publishes contiguous progress before it finishes releasing its write lock.
        if (_db.getCommitCount() < batch.through || !_inFlightCommitIDs.empty()) {
            return false;
        }
        if (!subscribing) {
            _pendingSynchronization.reset();
        }
    }
    try {
        if (!subscribing) {
            _finishSynchronization(batch.peerCommitCount);
            return _state != SQLiteNodeState::SYNCHRONIZING;
        }

        SINFO("Subscription complete, at commitCount #" << _db.getCommitCount() << " (" << _db.getCommittedHash() << "), FOLLOWING");
        _changeState(SQLiteNodeState::FOLLOWING);
        {
            lock_guard lock(_replicateMutex);
            _pendingSynchronization.reset();
        }
        _replicateCV.notify_all();
    } catch (const exception& e) {
        SWARN("Failed to finish synchronization: " << e.what() << ", re-SEARCHING.");
        if (auto* peer = subscribing ? _leadPeer.load() : _syncPeer) {
            _reconnectPeer(peer);
        }
        _changeState(SQLiteNodeState::SEARCHING);
    }
    return true;
}

void SQLiteNode::_finishSynchronization(SQLite::CommitID peerCommitCount)
{
    const auto count = _db.getCommitCount();
    if (count == peerCommitCount) {
        SINFO("Synchronization complete, at commitCount #" << count << " (" << _db.getCommittedHash() << "), WAITING");
        _syncPeer = nullptr;
        _changeState(SQLiteNodeState::WAITING);
        return;
    }
    if (count > peerCommitCount) {
        SWARN("We have more data (" << count << ") than our sync peer '" << _syncPeer->name
              << "' (" << peerCommitCount << "), reconnecting and SEARCHING.");
        _reconnectPeer(_syncPeer);
        _syncPeer = nullptr;
        _changeState(SQLiteNodeState::SEARCHING);
        return;
    }

    SINFO("Synchronization underway, at commitCount #" << count << " (" << _db.getCommittedHash() << "), "
          << peerCommitCount - count << " to go.");
    _updateSyncPeer();
    if (!_syncPeer) {
        SWARN("No usable _syncPeer but syncing not finished. Going to SEARCHING.");
        _changeState(SQLiteNodeState::SEARCHING);
        return;
    }
    _sendToPeer(_syncPeer, SData("SYNCHRONIZE"));
    _stateTimeout = STimeNow() + RECV_TIMEOUT + SRandom::rand64() % STIME_US_PER_S * 5;
}

void SQLiteNode::_updateSyncPeer()
{
    SQLitePeer* newSyncPeer = nullptr;
    SQLitePeer* potentialLeadPeer = nullptr;
    uint64_t commitCount = _db.getCommitCount();
    for (auto peer : _peerList) {
        // If either of these conditions are true, then we can't use this peer.
        if (!peer->loggedIn || peer->commitCount <= commitCount) {
            continue;
        }

        if (peer->forked) {
            SWARN("Hash mismatch. Can't choose peer " << peer->name << " due to previous hash mismatch.");
            continue;
        }

        // We want to sync, if possible, from a peer that is not the leader. So at this point, skip choosing it as the newSyncPeer.
        if (peer->state == SQLiteNodeState::STANDINGUP || peer->state == SQLiteNodeState::LEADING || peer->state == SQLiteNodeState::STANDINGDOWN) {
            SINFO("Skipping " << peer->name << " as sync choice because it's " << SQLiteNode::stateName(peer->state));
            potentialLeadPeer = peer;
            continue;
        }

        // Any peer that makes it to here is a usable peer, so it's by default better than nothing.
        if (!newSyncPeer) {
            newSyncPeer = peer;
        }
        // If the previous best peer and this one have the same latency (meaning they're probably both 0), the best one
        // is the one with the highest commit count.
        else if (newSyncPeer->latency == peer->latency) {
            if (peer->commitCount > newSyncPeer->commitCount) {
                newSyncPeer = peer;
            }
        }
        // If the existing best has no latency, then this peer is faster (because we just checked if they're equal and
        // 0 is the slowest latency value).
        else if (newSyncPeer->latency == 0) {
            newSyncPeer = peer;
        }
        // Finally, if this peer is faster than the best, but not 0 itself, it's the new best.
        else if (peer->latency != 0 && peer->latency < newSyncPeer->latency) {
            newSyncPeer = peer;
        }
    }

    // If we reached this point, it means that there are no other available peers to sync from, but leader
    // was a valid choice. In this case, let's use it as the newSyncPeer.
    if (!newSyncPeer && potentialLeadPeer) {
        SINFO("Choosing leader (" << potentialLeadPeer->name << ") as peer because we found no other options.");
        newSyncPeer = potentialLeadPeer;
    }

    // Log that we've changed peers.
    if (_syncPeer != newSyncPeer) {
        string from, to;
        if (_syncPeer) {
            from = _syncPeer->name + " (commit count=" + to_string(_syncPeer->commitCount) + "), latency="
                + to_string(_syncPeer->latency / 1000) + "ms";
        } else {
            from = "(NONE)";
        }
        if (newSyncPeer) {
            to = newSyncPeer->name + " (commit count=" + to_string(newSyncPeer->commitCount) + "), latency="
                + to_string(newSyncPeer->latency / 1000) + "ms";
        } else {
            to = "(NONE)";
        }

        // We see strange behavior when choosing peers. Peers are being chosen from distant data centers rather than
        // peers on the same LAN. This is extra diagnostic info to try and see why we don't choose closer ones.
        list<string> nonChosenPeers;
        for (auto peer : _peerList) {
            if (peer == newSyncPeer || peer == _syncPeer) {
                continue; // These ones we're already logging.
            } else if (!peer->loggedIn) {
                nonChosenPeers.push_back(peer->name + ":!loggedIn");
            } else if (peer->commitCount <= commitCount) {
                nonChosenPeers.push_back(peer->name + ":commit=" + to_string(peer->commitCount));
            } else {
                nonChosenPeers.push_back(peer->name + ":" + to_string(peer->latency / 1000) + "ms");
            }
        }
        SINFO("Updating SYNCHRONIZING peer from " << from << " to " << to << ". Not chosen: " << SComposeList(nonChosenPeers));

        // And save the new sync peer internally.
        _syncPeer = newSyncPeer;
    }
}

void SQLiteNode::_reconnectPeer(SQLitePeer* peer)
{
    SHMMM("Reconnecting to '" << peer->name << "'");
    peer->loggedIn = false;
    peer->shutdownSocket();
}

void SQLiteNode::_reconnectAll()
{
    for (auto peer : _peerList) {
        _reconnectPeer(peer);
    }

    // update() can run before the socket close callback. End this replay now so it can't finish on a closed connection.
    if (_pendingSynchronization.has_value()) {
        _onDisconnect(_state == SQLiteNodeState::SUBSCRIBING ? _leadPeer.load() : _syncPeer);
    }
}

bool SQLiteNode::majorityOfFollowersSubscribed() const
{
    // The lock lives here rather than in `_majoritySubscribed`, which is called from `_sendStandupResponse` with
    // `_stateMutex` already held.
    shared_lock<decltype(_stateMutex)> sharedLock(_stateMutex);
    return _majoritySubscribed();
}

bool SQLiteNode::_majoritySubscribed() const
{
    // Count up how may full and subscribed peers we have (A "full" peer is one that *isn't* a permafollower).
    int numFullPeers = 0;
    int numFullFollowers = 0;
    for (auto peer : _peerList) {
        if (!peer->permaFollower) {
            ++numFullPeers;
            if (peer->subscribed) {
                ++numFullFollowers;
            }
        }
    }

    // Done!
    return numFullFollowers * 2 >= numFullPeers;
}

void SQLiteNode::_handleBeginTransaction(SQLite& db, SQLitePeer* peer, const SData& message)
{
    // Each worker owns its handle until the received transaction has committed or rolled back.
    if (_state != SQLiteNodeState::FOLLOWING && _state != SQLiteNodeState::SYNCHRONIZING && _state != SQLiteNodeState::SUBSCRIBING) {
        STHROW("not receiving replication");
    }
    if (db.insideTransaction()) {
        STHROW("already in a transaction");
    }
    if (!message.isSet("NewHash")) {
        STHROW("missing NewHash");
    }
    if (message["NewHash"].empty() && !message.content.empty()) {
        STHROW("blank journal entry has a nonblank query");
    }

    const bool parallel = db.isExperimentalHCTree();
    if (!db.beginTransaction(parallel ? SQLite::TRANSACTION_TYPE::SHARED : SQLite::TRANSACTION_TYPE::EXCLUSIVE, !parallel)) {
        STHROW("failed to begin transaction");
    }

    // Inside transaction; get ready to back out on error
    //  decompress() is a no-op for non-zstd-framed input, so this works whether or not the leader is compressing.
    if (!message["NewHash"].empty() && !db.writeUnmodified(BedrockPlugin_Compression::decompress(message.content))) {
        STHROW("failed to write transaction");
    }
}

bool SQLiteNode::_handlePrepareTransaction(SQLite& db, SQLitePeer* peer, const SData& message, uint64_t dequeueTime)
{
    uint64_t prepareStartTime = STimeNow();
    if (!message.isSet("ID")) {
        STHROW("missing ID");
    }
    if (!message.isSet("NewHash")) {
        STHROW("missing NewHash");
    }
    if (_state != SQLiteNodeState::FOLLOWING && _state != SQLiteNodeState::SYNCHRONIZING && _state != SQLiteNodeState::SUBSCRIBING) {
        STHROW("not receiving replication");
    }

    bool success = true;
    if (!db.prepare(nullptr, nullptr, chrono::hours(24), nullptr, _getTransactionGUID(message["NewHash"]), _getReplicationInfo(message))) {
        SALERT("failed to prepare transaction");
        success = false;
        db.rollback();
    }

    // There's nothing left to approve -- leader has already committed anything it sends us -- so all we owe it is a
    // rough idea of how far along we are, which every message we send carries in its CommitCount header. Every tenth
    // commit is enough to keep leader current, and it's a floor rather than a schedule: sending one more often than
    // that is harmless. Permafollowers never respond at all.
    if (_state == SQLiteNodeState::FOLLOWING && _priority) {
        uint64_t currentCommitCount = db.getCommitCount();
        if (currentCommitCount % MIN_APPROVE_FREQUENCY == 0) {
            if (auto* leader = _leadPeer.load()) {
                _sendToPeer(leader, SData("FOLLOWER_STATUS"));
            }
        }
    } else if (_state == SQLiteNodeState::FOLLOWING) {
        PINFO("Would report status at transaction #" << db.getCommitCount() + 1 << " (" << db.getUncommittedHash()
              << "), but a permafollower -- keeping quiet.");
    }
    uint64_t leaderSentTimestamp = message.isSet("leaderSendTime") ? message.calcU64("leaderSendTime") : dequeueTime;
    uint64_t transitTimeUS = dequeueTime - leaderSentTimestamp;
    uint64_t applyTimeUS = STimeNow() - prepareStartTime;
    float transitTimeMS = (float) transitTimeUS / 1000.0;
    float applyTimeMS = (float) applyTimeUS / 1000.0;
    PINFO("[performance] Replicated transaction " << message.calcU64("ID") << ", sent by leader at " << leaderSentTimestamp
          << ", transit/dequeue time: " << transitTimeMS << "ms, applied in: " << applyTimeMS << "ms.");
    GlobalRecordMetric(Metric{.name = "bedrock.replication.dequeueTime", .type = MetricType::Timing,
                              .value = transitTimeUS / 1000.0});
    GlobalRecordMetric(Metric{.name = "bedrock.replication.queryTime", .type = MetricType::Timing,
                              .value = applyTimeUS / 1000.0});
    return success;
}

int SQLiteNode::_handleCommitTransaction(SQLite& db, SQLitePeer* peer, const uint64_t commandCommitCount, const string& commandCommitHash)
{
    // Commits the transaction that `_handlePrepareTransaction` just prepared, which completes replicating it.
    if (_state != SQLiteNodeState::FOLLOWING && _state != SQLiteNodeState::SYNCHRONIZING && _state != SQLiteNodeState::SUBSCRIBING) {
        STHROW("not receiving replication");
    }
    if (!db.isPrepared()) {
        STHROW("no outstanding transaction");
    }
    if (!db.isExperimentalHCTree() && commandCommitCount != db.getCommitCount() + 1) {
        STHROW("commit count mismatch. Expected: " + to_string(commandCommitCount) + ", but would actually be: "
               + to_string(db.getCommitCount() + 1));
    }
    if (commandCommitHash != db.getUncommittedHash()) {
        STHROW("hash mismatch:" + commandCommitHash + "!=" + db.getUncommittedHash() + ";");
    }

    SDEBUG("Committing current transaction because TRANSACTION: " << db.getUncommittedQuery());

    int result = db.commit(stateName(_state));
    if (result == SQLITE_BUSY_SNAPSHOT) {
        // conflict, bail out early.
        return result;
    }

    // Clear the list of committed transactions. We're following, so we don't need to send these.
    db.popCommittedTransactions();

    // Log timing info.
    // TODO: This is obsolete and replaced by timing info in BedrockCommand. This should be removed.
    db.logLastTransactionTiming(format("[performance] Committed follower transaction #{} ({}).", commandCommitCount, commandCommitHash), "SQLiteNode::_handleCommitTransaction");

    return result;
}

SQLiteNodeState SQLiteNode::leaderState() const
{
    shared_lock<decltype(_stateMutex)> sharedLock(_stateMutex);
    if (_leadPeer) {
        return _leadPeer.load()->state;
    }
    return SQLiteNodeState::UNKNOWN;
}

string SQLiteNode::leaderCommandAddress() const
{
    // Note: this can skip locking because it only accesses atomic variables in a predicatable order.
    // If there's a _leadPeer, we atomically get a copy of it. Because these can only point to our const list of peers,
    // once we have this value, we know that `_leadPeerCopy` is safe. It's either pointing at null, or a valid Peer
    // object.
    // Once we have this pointer, we can check if it's leading, which is an atomic operation, and if so, we can get
    // it's command address, which is also atomic.
    // These are not mutually atomic, but it doesn't matter, as this address can only be used for non-atomic network
    // operations anyway. The command address for peers doesn't actually change under normal circumstances anyway. The
    // riskiest thing here is getting a peer in the moment it's being unassigned as leader, in which case you could
    // return an address that had just turned invalid, but as mentioned above, you can only use this to make network
    // requests, which are inherently non-atomic.
    auto _leadPeerCopy = _leadPeer.load();
    if (_leadPeerCopy && _leadPeerCopy->state == SQLiteNodeState::LEADING) {
        return _leadPeerCopy->commandAddress;
    }
    return "";
}

void SQLiteNode::prePoll(fd_map& fdm) const
{
    shared_lock<decltype(_stateMutex)> sharedLock(_stateMutex);
    if (_port) {
        SFDset(fdm, _port->s, SREADEVTS);
    }
    for (SQLitePeer* peer : _peerList) {
        peer->prePoll(fdm);
    }
    for (auto socket : _unauthenticatedIncomingSockets) {
        STCPManager::prePoll(fdm, *socket);
    }
    _commitsToSend.prePoll(fdm);
}

STCPManager::Socket* SQLiteNode::_acceptSocket()
{
    // Initialize to 0 in case we don't accept anything. Note that this *does* overwrite the passed-in pointer.
    Socket* socket = nullptr;

    // Try to accept on the port and wrap in a socket
    sockaddr_in addr;
    if (_port) {
        int s = S_accept(_port->s, addr, false);
        if (s > 0) {
            // Received a socket, wrap
            SDEBUG("Accepting socket from '" << addr << "' on port '" << _port->host << "'");
            socket = new Socket(s, Socket::CONNECTED);
            socket->addr = addr;

            // Try to read immediately
            socket->recv();
        }
    }

    return socket;
}

void SQLiteNode::_processPeerMessages(uint64_t& nextActivity, SQLitePeer* peer, bool unlimited)
{
    try {
        size_t messagesDeqeued = 0;
        while (true) {
            SData message = peer->popMessage();
            _onMESSAGE(peer, message);
            messagesDeqeued++;
            if (messagesDeqeued >= 100 && !unlimited) {
                // We should run again immediately, we have more to do.
                nextActivity = STimeNow();
                break;
            }
        }
    } catch (const out_of_range& e) {
        // Ok, just no messages.
    }
}

void SQLiteNode::postPoll(fd_map& fdm, uint64_t& nextActivity)
{
    if (NODE_KILLED) {
        SWARN("Killed, skipping postPoll");
        return;
    }
    unique_lock<decltype(_stateMutex)> uniqueLock(_stateMutex);

    // Accept any new peers
    Socket* socket = nullptr;
    while ((socket = _acceptSocket())) {
        _unauthenticatedIncomingSockets.insert(socket);
    }

    // After we've run through the accepted sockets, we can probably remove most of them, as they're now associated
    // with peers, so we store any that we can remove in this list.
    list<Socket*> socketsToRemove;

    // Check each new connection for a LOGIN message.
    for (auto socket : _unauthenticatedIncomingSockets) {
        STCPManager::postPoll(fdm, *socket);
        try {
            if (socket->state.load() != Socket::CONNECTED) {
                STHROW("premature disconnect");
            }

            SData message;
            int messageSize = message.deserialize(socket->recvBuffer);
            if (messageSize) {
                socket->recvBuffer.consumeFront(messageSize);
                if (SIEquals(message.methodLine, "LOGIN")) {
                    SQLitePeer* peer = getPeerByName(message["Name"]);
                    if (peer) {
                        if (peer->setSocket(socket)) {
                            _onConnect(peer);
                            _sendPING(peer);
                            _onMESSAGE(peer, message);

                            // Connected OK, don't need in _unauthenticatedIncomingSockets anymore.
                            socketsToRemove.push_back(socket);
                        } else {
                            // If you're tempted to use the new socket to replace the old one because it seems more
                            // likely to be valid (i.e., the old one may have timed out from the other side) that's not
                            // the issue we're handling here. What can happen is that both peers can each try to
                            // connect to each other at the same time, and whichever one connects first will start a
                            // chain of messages that need to arrive in order. Accepting the second connection will
                            // interrupt that chain in a way that will cause the remote end to think you've had an
                            // error, and start over. So, once a connection is established, we should just use that one
                            // for all communication until it breaks.
                            STHROW("Peer " + peer->name + " seems already connected.");
                        }
                    } else {
                        STHROW("Unauthenticated node '" + message["Name"] + "' attempted to connected, rejecting.");
                    }
                } else {
                    STHROW("expecting LOGIN");
                }
            } else if (STimeNow() > socket->lastRecvTime + 5'000'000) {
                STHROW("Incoming socket didn't send a message for over 5s, closing.");
            }
        } catch (const SException& e) {
            SHMMM("Incoming connection failed from '" << socket->addr << "' (" << e.what() << ")");
            socketsToRemove.push_back(socket);
            delete socket;
        }
    }

    // Clean up any sockets that are dead or now authenticated.
    for (auto socket : socketsToRemove) {
        _unauthenticatedIncomingSockets.erase(socket);
    }

    // Now check established peer connections.
    for (SQLitePeer* peer : _peerList) {
        auto result = peer->postPoll(fdm, nextActivity);
        switch (result) {
            case SQLitePeer::PeerPostPollStatus::JUST_CONNECTED:
            {
                _onConnect(peer);
                _sendPING(peer);
                _processPeerMessages(nextActivity, peer);
            }
            break;

            case SQLitePeer::PeerPostPollStatus::SOCKET_ERROR:
            {
                _processPeerMessages(nextActivity, peer, true);
                SData reconnect("RECONNECT");
                reconnect["Reason"] = SOCKET_ERROR_REASON;
                _sendToPeer(peer, reconnect);
                _onPeerError(peer, true);
            }
            break;

            case SQLitePeer::PeerPostPollStatus::SOCKET_CLOSED:
            {
                _processPeerMessages(nextActivity, peer, true);
                peer->reset();
                _onDisconnect(peer);
            }
            break;

            case SQLitePeer::PeerPostPollStatus::OK:
            {
                auto lastRecvTime = peer->lastRecvTime();
                auto now = STimeNow();
                auto elapsed = (now - lastRecvTime);
                if (lastRecvTime && elapsed > SQLiteNode::RECV_TIMEOUT - 5 * STIME_US_PER_S) {
                    // Ping the peer (unless it's been less that 1 second since the last ping).
                    if (now > (peer->lastPingTime + 1'000'000)) {
                        SINFO("Close to timeout (" << elapsed << "us since last activity), sending PING to peer '" << peer->name << "'");
                        peer->lastPingTime = now;
                        _sendPING(peer);
                    }
                }

                _processPeerMessages(nextActivity, peer);
            }
            break;
        }
    }

    // Tell peers right away when our command port is blocked or unblocked, so they stop or resume forwarding commands
    // to us without waiting for our next state change. Every STATE carries `CommandPortBlocked`.
    if (_server.isCommandPortBlocked() != _lastSentCommandPortBlocked) {
        SINFO("Command port is now " << (_lastSentCommandPortBlocked ? "unblocked" : "blocked") << ", sending STATE to peers.");
        _sendSTATE();
    }

    // Just clear this, it doesn't matter what the contents are.
    _commitsToSend.postPoll(fdm);
    _commitsToSend.clear();
}

void SQLiteNode::notifyCommit() const
{
    // The sync thread checks all pending work after waking, so one notification is enough.
    // Coalescing notifications keeps replication workers from filling the pipe.
    if (_commitsToSend.empty()) {
        _commitsToSend.push(true);
    }
}

void SQLiteNode::_sendPING(SQLitePeer* peer)
{
    // Send a PING message, including our current timestamp
    SASSERT(peer);
    SData ping("PING");
    ping["Timestamp"] = SToStr(STimeNow());
    peer->sendMessage(_addPeerHeaders(ping));
}

SQLitePeer* SQLiteNode::getPeerByName(const string& name) const
{
    // Binary search for the peer by name
    SQLitePeer searchPeer(name, "", STable(), 1);
    auto it = lower_bound(_peerList.begin(), _peerList.end(), &searchPeer, [](const SQLitePeer* peer1, const SQLitePeer* peer2) {
        return peer1->name < peer2->name;
                                                                                                                                                                    });
    if (it != _peerList.end() && (*it)->name == name) {
        return *it;
    }
    return nullptr;
}

const string& SQLiteNode::stateName(SQLiteNodeState state)
{
    static string placeholder = "";
    static map<SQLiteNodeState, string> lookup = {
        {SQLiteNodeState::UNKNOWN, "UNKNOWN"},
        {SQLiteNodeState::SEARCHING, "SEARCHING"},
        {SQLiteNodeState::SYNCHRONIZING, "SYNCHRONIZING"},
        {SQLiteNodeState::WAITING, "WAITING"},
        {SQLiteNodeState::STANDINGUP, "STANDINGUP"},
        {SQLiteNodeState::LEADING, "LEADING"},
        {SQLiteNodeState::STANDINGDOWN, "STANDINGDOWN"},
        {SQLiteNodeState::SUBSCRIBING, "SUBSCRIBING"},
        {SQLiteNodeState::FOLLOWING, "FOLLOWING"},
    };
    auto it = lookup.find(state);
    if (it == lookup.end()) {
        return placeholder;
    } else {
        return it->second;
    }
}

SQLiteNodeState SQLiteNode::stateFromName(const string& name)
{
    const string normalizedName = SToUpper(name);
    static map<string, SQLiteNodeState> lookup = {
        {"SEARCHING", SQLiteNodeState::SEARCHING},
        {"SYNCHRONIZING", SQLiteNodeState::SYNCHRONIZING},
        {"WAITING", SQLiteNodeState::WAITING},
        {"STANDINGUP", SQLiteNodeState::STANDINGUP},
        {"LEADING", SQLiteNodeState::LEADING},
        {"STANDINGDOWN", SQLiteNodeState::STANDINGDOWN},
        {"SUBSCRIBING", SQLiteNodeState::SUBSCRIBING},
        {"FOLLOWING", SQLiteNodeState::FOLLOWING},
    };
    auto it = lookup.find(normalizedName);
    if (it == lookup.end()) {
        return SQLiteNodeState::UNKNOWN;
    } else {
        return it->second;
    }
}

void SQLiteNode::kill()
{
    NODE_KILLED = true;
    for (SQLitePeer* peer : _peerList) {
        SWARN("Killing peer: " << peer->name);
        peer->reset();
    }
    // Free the port when killing the node connections. That way we'll be
    // able to reuse the port immediately if we need to restart the node.
    _port = nullptr;
}

string SQLiteNode::_getLostQuorumLogMessage() const
{
    string lostQuorumMessage;
    if (_lastLostQuorum) {
        lostQuorumMessage = " Lost Quorum at: " + STIMESTAMP_MS(_lastLostQuorum) + " (" +
            to_string((double) (STimeNow() - _lastLostQuorum) / 1000000.0) + " seconds ago).";
    }

    return lostQuorumMessage;
}

void SQLiteNode::_sendStandupResponse(SQLitePeer* peer, const SData& message)
{
    // STANDINGUP: When a peer announces it intends to stand up, we immediately respond with approval or
    // denial. We determine this by checking to see if there is any  other peer who is already leader or
    // also trying to stand up.
    SData response("STANDUP_RESPONSE");

    // Parrot back the node's attempt count so that it can differentiate stale responses.
    response["StateChangeCount"] = message["StateChangeCount"];

    // Reason we would deny, if we do.
    if (peer->permaFollower) {
        // We think it's a permafollower, deny
        PHMMM("Permafollower trying to stand up, denying.");
        response["Response"] = "deny";
        response["Reason"] = "You're a permafollower";
        _sendToPeer(peer, response);
        return;
    }

    // What's our state
    if (SWITHIN(SQLiteNodeState::STANDINGUP, _state, SQLiteNodeState::STANDINGDOWN)) {
        // Oh crap, it's trying to stand up while we're leading. Who is higher priority?
        if (peer->priority > _priority) {
            // The other peer is a higher priority than us, so we should stand down (maybe it crashed, we
            // came up as leader, and now it's been brought back up). We'll want to stand down here, but we
            // do it gracefully so that we won't lose any transactions in progress.
            if (_state == SQLiteNodeState::STANDINGUP) {
                PWARN("Higher-priority peer is trying to stand up while we are STANDINGUP, SEARCHING.");
                _changeState(SQLiteNodeState::SEARCHING);
            } else if (_state == SQLiteNodeState::LEADING) {
                PINFO("Higher-priority peer is trying to stand up while we are LEADING, STANDINGDOWN.");
                _changeState(SQLiteNodeState::STANDINGDOWN);
            } else {
                PWARN("Higher-priority peer is trying to stand up while we are STANDINGDOWN, continuing.");
            }
        } else {
            // Deny because we're currently in the process of leading and we're higher priority.
            response["Response"] = "deny";
            response["Reason"] = "I am leading";

            // Hmm, why is a lower priority peer trying to stand up? Is it possible we're no longer in
            // control of the cluster? Let's see how many nodes are subscribed.
            if (_majoritySubscribed()) {
                // we have a majority of the cluster, so ignore this oddity.
                PHMMM("Lower-priority peer is trying to stand up while we are " << stateName(_state)
                      << " with a majority of the cluster; denying and ignoring.");
            } else {
                // We don't have a majority of the cluster -- maybe it knows something we don't?  For
                // example, it could be that the rest of the cluster has forked away from us. This can
                // happen if the leader hangs while processing a command: by the time it finishes, the
                // cluster might have elected a new leader, forked, and be a thousand commits in the future.
                // In this case, let's just reset everything anyway to be safe.
                PWARN("Lower-priority peer is trying to stand up while we are " << stateName(_state)
                      << ", but we don't have a majority of the cluster so reconnecting and SEARCHING.");
                _reconnectAll();
                // TODO: This puts us in an ambiguous state if we switch to SEARCHING from LEADING,
                // without going through the STANDDOWN process. We'll need to handle it better, but it's
                // unclear if this can ever happen at all. exit() may be a reasonable strategy here.
                _changeState(SQLiteNodeState::SEARCHING);
            }
        }
    } else {
        // Approve if nobody else is trying to stand up
        response["Response"] = "approve"; // Optimistic; will override
        for (auto otherPeer : _peerList) {
            if (otherPeer != peer) {
                // See if it's trying to be leader
                if (otherPeer->state == SQLiteNodeState::STANDINGUP || otherPeer->state == SQLiteNodeState::LEADING || otherPeer->state == SQLiteNodeState::STANDINGDOWN) {
                    // We need to contest this standup
                    response["Response"] = "deny";
                    response["Reason"] = "peer '" + otherPeer->name + "' is '" + stateName(otherPeer->state) + "'";
                    break;
                }
            }
        }
    }

    // Send the response
    if (SIEquals(response["Response"], "approve")) {
        PINFO("Approving standup request");
    } else {
        PHMMM("Not approving standup request because " << response["Reason"]);
    }
    _sendToPeer(peer, response);
}

void SQLiteNode::_dieIfForkedFromCluster()
{
    size_t quorumNodeCount = 0;
    size_t forkedFullPeerCount = 0;
    for (const auto& p : _peerList) {
        if (!p->permaFollower) {
            quorumNodeCount++;
            if (p->forked) {
                forkedFullPeerCount++;
            }
        }
    }

    // Increase quorumNodeCount if *I* am not a permafollower
    if (_configuredPriority != 0) {
        quorumNodeCount++;
    }

    if (forkedFullPeerCount >= (quorumNodeCount + 1) / 2) {
        SERROR("I have forked from over half the cluster (" << forkedFullPeerCount << " nodes). This is unrecoverable." << _getLostQuorumLogMessage());
    }
}

int SQLiteNode::setPriority(int newPriority)
{
    // Let's lock _stateMutex here since we'll be changing the priority, which
    // can change the state to SEARCHING.
    unique_lock<decltype(_stateMutex)> lock(_stateMutex);
    if (newPriority < 0 || newPriority == 1) {
        STHROW("400 Invalid priority");
    }

    // Single pass over the peer list to gather everything we need:
    //   - otherFullPeers: count of non-permafollower peers (used for quorum check on demotion)
    //   - higherPriorityFollowingPeer: a peer currently FOLLOWING us with priority > newPriority
    //     (used below to force a stand-down if we end up no longer the highest-priority node)
    SQLitePeer* higherPriorityFollowingPeer = nullptr;
    int otherFullPeers = 0;
    for (auto peer : _peerList) {
        if (!peer->permaFollower) {
            ++otherFullPeers;
        }
        if (!peer->loggedIn) {
            continue;
        }

        // Priorities other than 0 must be unique across the cluster (the LOGIN handler enforces
        // this at connect-time, but we should reject at change-time too so we never put the
        // cluster into a conflicting state). Priority 0 is the permafollower marker — multiple
        // permafollowers are fine.
        if (newPriority > 0 && peer->priority == newPriority) {
            STHROW("409 Priority " + to_string(newPriority) + " already in use by " + peer->name);
        }
        if (peer->priority > newPriority && peer->state == SQLiteNodeState::FOLLOWING) {
            higherPriorityFollowingPeer = peer;
        }
    }

    // If demoting self to permafollower, ensure the remaining full peers still
    // satisfy quorum. Minimum full peers required is ceil(totalClusterSize / 2):
    // a 6-node cluster needs ≥3, a 4-node cluster needs ≥2, etc.
    if (newPriority == 0 && _priority > 0) {
        const int totalClusterSize = static_cast<int>(_peerList.size()) + 1;
        const int minFullPeersForQuorum = (totalClusterSize + 1) / 2;
        if (otherFullPeers < minFullPeersForQuorum) {
            STHROW("409 Demoting would break quorum");
        }
    }

    const int oldConfiguredPriority = _configuredPriority;
    if (oldConfiguredPriority == newPriority) {
        SINFO("Priority unchanged at " << newPriority);
        return oldConfiguredPriority;
    }
    SINFO("Changing node configuredPriority", {{"oldPriority", to_string(oldConfiguredPriority)}, {"newPriority", to_string(newPriority)}});
    _configuredPriority.store(newPriority);

    const int oldPriority = _priority;

    // When oldPriority is -1 or 1, it means we're in a transitional state (STANDDOWN or WAITING) where priority doesn't
    // matter we'll rewrite it with configuredPriority. Let's keep the old _priority until we transition out of that state.
    // This prevents weird cases where we would broadcast to other peers that we have a high priority when we're not ready
    // to lead, and get stuck in a loop of trying to stand up and then immediately standing down again.
    if (oldPriority == -1 || oldPriority == 1) {
        SINFO("Previous priority indicates that we're either in STANDDOWN or WAITING. Do not change it, it will be changed later.", {{"oldPriority", to_string(oldPriority)}});
        return oldConfiguredPriority;
    }

    _priority.store(newPriority);

    // All peers will receive the new state and priority.
    _sendSTATE();

    // Force a transition if we were leading and there's a following peer with
    // higher priority than ours. Also force a transition if we're following
    // and there's a leader with lower priority.
    if (_state == SQLiteNodeState::LEADING && higherPriorityFollowingPeer) {
        SINFO("Forcing state transition to STANDINGDOWN because peer '" << higherPriorityFollowingPeer->name
              << "' has higher priority (" << higherPriorityFollowingPeer->priority << " > " << newPriority << ").");
        _changeState(SQLiteNodeState::STANDINGDOWN);
    } else if (_state == SQLiteNodeState::FOLLOWING && _leadPeer) {
        auto leadPeer = _leadPeer.load();
        if (leadPeer->loggedIn &&
            leadPeer->state == SQLiteNodeState::LEADING &&
            leadPeer->priority < newPriority
        ) {
            // Re-traverse via SEARCHING so the WAITING state can reset every peer's
            // standupResponse to NONE before STANDINGUP counts approvals.
            SINFO("Forcing state transition to SEARCHING because I should be leader with new priority (" << newPriority << " > " << leadPeer->priority << ")");
            _changeState(SQLiteNodeState::SEARCHING);
        }
    }
    return oldConfiguredPriority;
}
