#include <libstuff/libstuff.h>
#include <plugins/Compression.h>
#include <sqlitecluster/SQLiteCommand.h>
#include <sqlitecluster/SQLiteCore.h>
#include <sqlitecluster/SQLiteNode.h>
#include <sqlitecluster/SQLitePeer.h>
#include <sqlitecluster/SQLiteServer.h>
#include <test/lib/BedrockTester.h>
#include <test/lib/CommitPause.h>

#include <unistd.h>
#include <cstring>
#include <filesystem>
#include <future>
#include <thread>

class SQLiteNodeTester {
public:
    static SQLitePeer* getSyncPeer(SQLiteNode& node)
    {
        return node._syncPeer;
    }

    static void updateSyncPeer(SQLiteNode& node)
    {
        node._updateSyncPeer();
    }

    static void updateCommandPortForWALSize(SQLiteNode& node, uint64_t outstandingFramesToCheckpoint)
    {
        node._updateCommandPortForWALSize(outstandingFramesToCheckpoint);
    }

    // Drive one response through the same worker notifications that wake the server's poll loop.
    static bool finishBatch(SQLiteNode& node)
    {
        const auto deadline = STimeNow() + 5 * STIME_US_PER_S;
        while (node._pendingSynchronization.has_value()) {
            node.update();
            if (!node._pendingSynchronization.has_value()) {
                break;
            }
            const auto now = STimeNow();
            if (now >= deadline) {
                return false;
            }
            fd_map fdm;
            node._commitsToSend.prePoll(fdm);
            S_poll(fdm, deadline - now);
            node._commitsToSend.postPoll(fdm);
            node._commitsToSend.clear();
        }
        return true;
    }
};

class TestServer : public SQLiteServer {
public:
    list<string> commandPortBlockReasons;
    list<string> commandPortUnblockReasons;
    bool failNextFollow = false;

    TestServer() : SQLiteServer()
    {
    }

    virtual bool canStandDown()
    {
        return true;
    }

    virtual void onNodeLogin(SQLitePeer* peer)
    {
    }

    virtual void notifyStateChangeToPlugins(SQLite& db, SQLiteNodeState newState)
    {
        if (newState == SQLiteNodeState::FOLLOWING && failNextFollow) {
            failNextFollow = false;
            STHROW("Test plugin failed to enter FOLLOWING");
        }
    }

    virtual void blockCommandPort(const string& reason)
    {
        commandPortBlockReasons.push_back(reason);
    };
    virtual void unblockCommandPort(const string& reason)
    {
        commandPortUnblockReasons.push_back(reason);
    };

    bool commandPortBlocked = false;
    virtual bool isCommandPortBlocked() const
    {
        return commandPortBlocked;
    }
};

struct SQLiteNodeTest : tpunit::TestFixture
{
    SQLiteNodeTest() : tpunit::TestFixture("SQLiteNode",
                                           BEFORE_CLASS(SQLiteNodeTest::setup),
                                           AFTER_CLASS(SQLiteNodeTest::teardown),
                                           AFTER(SQLiteNodeTest::rollback),
                                           TEST(SQLiteNodeTest::testPoolReservesReplicationCapacity),
                                           TEST(SQLiteNodeTest::testFindSyncPeer),
                                           TEST(SQLiteNodeTest::testCommandPortBlockedForWALSize),
                                           TEST(SQLiteNodeTest::testForwardingSkipsBlockedPeers),
                                           TEST(SQLiteNodeTest::testGetPeerByName),
                                           TEST(SQLiteNodeTest::testAllBlankJournal),
                                           TEST(SQLiteNodeTest::testPrepareGUID),
                                           TEST(SQLiteNodeTest::testGenerateGUID),
                                           TEST(SQLiteNodeTest::testBlankHashHistory),
                                           TEST(SQLiteNodeTest::testBlankAgreement),
                                           TEST(SQLiteNodeTest::testBlankCommitFailure),
                                           TEST(SQLiteNodeTest::testGUIDHashFailures),
                                           TEST(SQLiteNodeTest::testReplicationRequiresLeader),
                                           TEST(SQLiteNodeTest::testSynchronizationRequests),
                                           TEST(SQLiteNodeTest::testInterruptedSubscription),
                                           TEST(SQLiteNodeTest::testReconnectDuringReplay),
                                           TEST(SQLiteNodeTest::testCommandPortReopensAfterReplay),
                                           TEST(SQLiteNodeTest::testCommitWakeupCoalescing),
                                           TEST(SQLiteNodeTest::testReplicationShutdownDeadline),
                                           TEST(SQLiteNodeTest::testReplicationHandleLifetime),
                                           TEST(SQLiteNodeTest::testSynchronizeCommitFailure),
                                           TEST(SQLiteNodeTest::testSynchronizeWriteFailure),
                                           TEST(SQLiteNodeTest::testSynchronizeConstraintFailure),
                                           TEST(SQLiteNodeTest::testSynchronizeHashMismatch))
    {
    }

    // Filename for temp DB.
    char filename[17] = "br_sync_dbXXXXXX";

    TestServer server;
    atomic<int> configuredPriority{1};
    atomic<uint64_t> maxOutstandingWALFrames{0};
    string peerList = "host1.fake:15555?nodeName=peer1,host2.fake:16666?nodeName=peer2,host3.fake:17777?nodeName=peer3,host4.fake:18888?nodeName=peer4";
    shared_ptr<SQLitePool> dbPool;

    void setup()
    {
        // This exposes just enough to test the peer selection logic.
        int fd = mkstemp(filename);
        close(fd);
        dbPool = make_shared<SQLitePool>(0, filename, 1000000, 5000, 0, 0, BedrockTester::ENABLE_HCTREE);
    }

    void teardown()
    {
        dbPool.reset();
        unlink(filename);
        unlink((string(filename) + "-pagemap").c_str());
        for (const auto& entry : filesystem::directory_iterator(".")) {
            const string name = entry.path().filename().string();
            if (SStartsWith(name, string(filename) + "-log-")) {
                unlink(entry.path().c_str());
            }
        }
    }

    void rollback()
    {
        // Keep a failed assertion from leaving the fixture's shared handle locked for the next test.
        dbPool->getBase().rollback();
        dbPool->getBase().setCommitEnabled(true);
        maxOutstandingWALFrames = 0;
    }

    void restartDB()
    {
        dbPool.reset();
        dbPool = make_shared<SQLitePool>(0, filename, 1000000, 5000, 0, 0, BedrockTester::ENABLE_HCTREE);
    }

    void testPoolReservesReplicationCapacity()
    {
        SQLiteScopedHandle pluginHandle(*dbPool, dbPool->getIndex(false));
        vector<size_t> reservedIndices;
        for (size_t i = 0; i < SQLiteNode::PARALLEL_REPLICATION_THREADS + 1; ++i) {
            auto next = async(launch::async, [this]() {
                return dbPool->getIndex(false);
                                                                                        });
            const auto status = next.wait_for(chrono::seconds(5));
            EXPECT_TRUE(status == future_status::ready);
            if (status != future_status::ready) {
                // Release a slot so a capacity regression cannot leave the test waiting forever.
                pluginHandle.release();
            }
            reservedIndices.push_back(next.get());
            if (status != future_status::ready) {
                break;
            }
        }
        EXPECT_EQUAL(reservedIndices.size(), SQLiteNode::PARALLEL_REPLICATION_THREADS + 1);
        for (size_t index : reservedIndices) {
            dbPool->returnToPool(index);
        }
    }

    void testFindSyncPeer()
    {
        SQLiteNode testNode(server, dbPool, "test", "localhost:19998", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");

        // Do a base test, with one peer with no latency.
        SQLitePeer* fastest = nullptr;
        for (auto peer : testNode._peerList) {
            int peerNum = peer->name[4] - 48;
            peer->loggedIn = true;
            peer->setCommit(10000000 + peerNum, "", 10000000 + peerNum);

            // 0, 100, 200, 300.
            peer->latency = (peerNum - 1) * 100;

            // Our fastest should be `peer2`, it has lowest non-zero latency.
            if (peer->name == "peer2") {
                fastest = peer;
            }
        }
        SQLiteNodeTester::updateSyncPeer(testNode);
        ASSERT_EQUAL(SQLiteNodeTester::getSyncPeer(testNode), fastest);

        // See what happens when another peer becomes faster.
        for (auto peer : testNode._peerList) {
            // New fastest is peer 3.
            if (peer->name == "peer3") {
                peer->latency = 50;
                fastest = peer;
            }
        }
        SQLiteNodeTester::updateSyncPeer(testNode);
        ASSERT_EQUAL(SQLiteNodeTester::getSyncPeer(testNode), fastest);

        // And see what happens if our fastest peer logs out.
        for (auto peer : testNode._peerList) {
            if (peer->name == "peer3") {
                peer->loggedIn = false;
                peer->latency = 50;
            }

            // 2 is fastest again.
            if (peer->name == "peer2") {
                fastest = peer;
            }
        }
        SQLiteNodeTester::updateSyncPeer(testNode);
        ASSERT_EQUAL(SQLiteNodeTester::getSyncPeer(testNode), fastest);

        // And then if our previously 0 latency peer gets (fast) latency data.
        for (auto peer : testNode._peerList) {
            // New fastest is peer 3.
            if (peer->name == "peer1") {
                peer->latency = 75;
                fastest = peer;
            }
        }
        SQLiteNodeTester::updateSyncPeer(testNode);
        ASSERT_EQUAL(SQLiteNodeTester::getSyncPeer(testNode), fastest);

        // Now none of our peers have latency data, but one has more commits.
        for (auto peer : testNode._peerList) {
            peer->latency = 0;

            // 4 had highest commit count.
            if (peer->name == "peer4") {
                fastest = peer;
            }
        }
        SQLiteNodeTester::updateSyncPeer(testNode);
        ASSERT_EQUAL(SQLiteNodeTester::getSyncPeer(testNode), fastest);
    }

    void testCommandPortBlockedForWALSize()
    {
        TestServer testServer;
        SQLiteNode testNode(testServer, dbPool, "test", "localhost:19998", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");

        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 300'000);
        ASSERT_TRUE(testServer.commandPortBlockReasons.empty());

        maxOutstandingWALFrames = 100'000;
        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 150'000);
        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 120'000);
        ASSERT_EQUAL(testServer.commandPortBlockReasons, list<string>{"WAL_TOO_LARGE"});

        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 100'000);
        ASSERT_TRUE(testServer.commandPortUnblockReasons.empty());

        maxOutstandingWALFrames = 0;
        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 150'000);
        SQLiteNodeTester::updateCommandPortForWALSize(testNode, 100'000);
        ASSERT_EQUAL(testServer.commandPortUnblockReasons, list<string>{"WAL_TOO_LARGE"});
    }

    void testForwardingSkipsBlockedPeers()
    {
        TestServer testServer;
        SQLiteNode testNode(testServer, dbPool, "test", "localhost:19998", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");

        // Our own block status goes out with STATE, which records what we last broadcast, and not with every message.
        EXPECT_FALSE(testNode._addPeerHeaders(SData("PING")).isSet("CommandPortBlocked"));
        testServer.commandPortBlocked = true;
        testNode._sendSTATE();
        EXPECT_TRUE(testNode._lastSentCommandPortBlocked);
        testServer.commandPortBlocked = false;
        testNode._sendSTATE();
        EXPECT_FALSE(testNode._lastSentCommandPortBlocked);

        // peer1 leads, peer2 and peer3 follow on leader's version, and peer4 follows on a different version.
        for (auto peer : testNode._peerList) {
            peer->state = peer->name == "peer1" ? SQLiteNodeState::LEADING : SQLiteNodeState::FOLLOWING;
            peer->version = peer->name == "peer4" ? "2.0" : "1.0";
            peer->commandAddress = peer->name + ":8890";
            peer->loggedIn = true;
        }
        testNode._leadPeer = testNode.getPeerByName("peer1");
        SQLitePeer* peer2 = testNode.getPeerByName("peer2");
        SQLitePeer* peer3 = testNode.getPeerByName("peer3");

        auto receive = [&](SQLitePeer* peer, const string& method, const string& blocked) {
            SData message(method);
            message["Timestamp"] = SToStr(STimeNow());
            message["CommitCount"] = "0";
            message["Hash"] = "";
            message["State"] = "FOLLOWING";
            message["Priority"] = "100";
            message["Version"] = "1.0";
            if (!blocked.empty()) {
                message["CommandPortBlocked"] = blocked;
            }
            testNode._onMESSAGE(peer, message);
        };
        auto eligibleAddresses = [&]() {
            set<string> addresses;
            for (int i = 0; i < 100; i++) {
                addresses.insert(testNode.getEligibleFollowerForForwardingAddress());
            }
            return addresses;
        };

        EXPECT_EQUAL(eligibleAddresses(), (set<string>{"peer2:8890", "peer3:8890"}));

        // Only LOGIN and STATE carry the status, so it's ignored on other messages.
        receive(peer2, "PING", "true");
        EXPECT_FALSE(peer2->commandPortBlocked);

        // A blocked follower is skipped.
        receive(peer2, "STATE", "true");
        EXPECT_TRUE(peer2->commandPortBlocked);
        EXPECT_EQUAL(eligibleAddresses(), set<string>{"peer3:8890"});

        // A STATE without the header (from an older version) leaves the status alone.
        receive(peer2, "STATE", "");
        EXPECT_TRUE(peer2->commandPortBlocked);

        // With every follower blocked, there's nothing to forward to.
        receive(peer3, "STATE", "true");
        EXPECT_EQUAL(eligibleAddresses(), set<string>{""});

        // Unblocking makes the follower eligible again.
        receive(peer2, "STATE", "false");
        EXPECT_FALSE(peer2->commandPortBlocked);
        EXPECT_EQUAL(eligibleAddresses(), set<string>{"peer2:8890"});

        // A reset clears the status, and a peer that logs in blocked is skipped.
        peer3->reset();
        EXPECT_FALSE(peer3->commandPortBlocked);
        receive(peer3, "LOGIN", "true");
        EXPECT_TRUE(peer3->commandPortBlocked);
        EXPECT_EQUAL(eligibleAddresses(), set<string>{"peer2:8890"});
    }

    void testGetPeerByName()
    {
        {
            SQLiteNode testNode(server, dbPool, "test", "localhost:19998", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            ASSERT_EQUAL(testNode.getPeerByName("peer3")->name, "peer3");
            ASSERT_EQUAL(testNode.getPeerByName("peer9"), nullptr);
        }
        {
            // It also works when the peer list isn't pre-sorted
            string unsortedPeerList = "host1.fake:15555?nodeName=peerZ,host2.fake:16666?nodeName=peer1,host3.fake:17777?nodeName=peer0,host4.fake:18888?nodeName=peerBanana";
            SQLiteNode testNode(server, dbPool, "test", "localhost:19998", unsortedPeerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            ASSERT_EQUAL(testNode.getPeerByName("peer1")->name, "peer1");
            ASSERT_EQUAL(testNode.getPeerByName("peerBanana")->name, "peerBanana");
            ASSERT_EQUAL(testNode.getPeerByName("peer9"), nullptr);
        }
    }

    void testSynchronizeCommitFailure()
    {
        testReplicationFailure("commit");
    }

    void testSynchronizeWriteFailure()
    {
        testReplicationFailure("write");
    }

    void testSynchronizeHashMismatch()
    {
        testReplicationFailure("hash");
    }

    void testSynchronizeConstraintFailure()
    {
        testReplicationFailure("constraint");
    }

    void testAllBlankJournal()
    {
        const uint64_t batchSize = 8 * SQLiteNode::PARALLEL_REPLICATION_THREADS;
        const uint64_t lastID = 1 + batchSize + 1;
        {
            SQLite& db = dbPool->getBase();
            ASSERT_EQUAL(db.getCommitCount(), 1ull);
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            SQLitePeer* peer = node.getPeerByName("peer1");
            node._changeState(SQLiteNodeState::SYNCHRONIZING);
            node._syncPeer = peer;
            peer->loggedIn = true;
            SData response("SYNCHRONIZE_RESPONSE");
            response["CommitCount"] = to_string(lastID);
            response["Hash"] = "";
            response["HashCommitID"] = "0";
            response["NumCommits"] = to_string(batchSize + 1);
            for (uint64_t i = 2; i <= lastID; ++i) {
                SData commit("COMMIT");
                commit["CommitIndex"] = to_string(i);
                commit["Hash"] = "";
                response.content += commit.serialize();
            }
            node._onMESSAGE(peer, response);
            ASSERT_TRUE(SQLiteNodeTester::finishBatch(node));
            EXPECT_TRUE(node.getState() == SQLiteNodeState::WAITING);
            EXPECT_EQUAL(db.getCommitCount(), lastID);
            EXPECT_EQUAL(db.getCommitState().hashCommitID, 0ull);
            EXPECT_TRUE(db.getCommittedHash().empty());
            peer->setCommit(1, "", 0);
            SData outgoing("SYNCHRONIZE_RESPONSE");
            node._queueSynchronize(&node, peer, db, outgoing, false);
            EXPECT_EQUAL(outgoing.calcU64("NumCommits"), batchSize);
            EXPECT_FALSE(outgoing.isSet("hashMismatchNumber"));
            SData approval("SUBSCRIPTION_APPROVED");
            node._queueSynchronize(&node, peer, db, approval, true);
            EXPECT_EQUAL(approval.calcU64("NumCommits"), batchSize + 1);
            peer->setCommit(1 + batchSize, "", 0);
            SData remainder("SYNCHRONIZE_RESPONSE");
            node._queueSynchronize(&node, peer, db, remainder, false);
            EXPECT_EQUAL(remainder["NumCommits"], "1");
            SData last;
            ASSERT_GREATER_THAN(last.deserialize(remainder.content), 0);
            EXPECT_EQUAL(last.calcU64("CommitIndex"), lastID);
            peer->setCommit(2, "nonblank hash", 2);
            SData mismatch("SYNCHRONIZE_RESPONSE");
            node._queueSynchronize(&node, peer, db, mismatch, true);
            EXPECT_TRUE(mismatch.isSet("hashMismatchNumber"));
        }
        restartDB();
        EXPECT_EQUAL(dbPool->getBase().getCommitCount(), lastID);
        EXPECT_EQUAL(dbPool->getBase().getCommitState().hashCommitID, 0ull);
        EXPECT_TRUE(dbPool->getBase().getCommittedHash().empty());
    }

    void testBlankAgreement()
    {
        SQLite& db = dbPool->getBase();
        ASSERT_TRUE(db.beginTransaction());
        ASSERT_TRUE(db.writeUnmodified("CREATE TABLE IF NOT EXISTS agreementTest (id INTEGER);"));
        ASSERT_TRUE(db.prepare());
        ASSERT_EQUAL(db.commit(), SQLITE_OK);
        const auto anchor = db.getCommitState();
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.prepare(nullptr, nullptr, chrono::hours(24), nullptr, ""));
            ASSERT_EQUAL(db.commit(), SQLITE_OK);
        }
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        SQLitePeer* peer = node.getPeerByName("peer1");
        const SData headers = node._addPeerHeaders(SData("STATE"));
        EXPECT_EQUAL(headers.calcU64("CommitCount"), anchor.commitCount + 3);
        EXPECT_EQUAL(headers.calcU64("HashCommitID"), anchor.hashCommitID);
        EXPECT_EQUAL(headers["Hash"], anchor.hash);

        for (uint64_t blanks = 0; blanks <= 3; ++blanks) {
            peer->reset();
            SData login("LOGIN");
            login["CommitCount"] = to_string(anchor.commitCount + blanks);
            login["Hash"] = anchor.hash;
            login["Priority"] = "2";
            login["State"] = "SEARCHING";
            login["Version"] = "1.0";
            // Exercise rollout fallback when the peer's latest entry is nonblank.
            if (blanks) {
                login["HashCommitID"] = to_string(anchor.hashCommitID);
            }
            node._onMESSAGE(peer, login);
            EXPECT_TRUE(peer->loggedIn);
            EXPECT_FALSE(peer->forked);
            uint64_t count, hashID;
            string hash;
            peer->getCommit(count, hash, hashID);
            EXPECT_EQUAL(count, anchor.commitCount + blanks);
            EXPECT_EQUAL(hashID, anchor.hashCommitID);
            EXPECT_EQUAL(hash, anchor.hash);
            SData response("SYNCHRONIZE_RESPONSE");
            node._queueSynchronize(&node, peer, db, response, true);
            EXPECT_FALSE(response.isSet("hashMismatchNumber"));
            EXPECT_EQUAL(response.calcU64("NumCommits"), 3 - blanks);
            string content = response.content;
            for (uint64_t i = blanks + 1; i <= 3; ++i) {
                SData commit;
                const size_t size = commit.deserialize(content);
                ASSERT_TRUE(size > 0);
                content.erase(0, size);
                EXPECT_EQUAL(commit.calcU64("CommitIndex"), anchor.commitCount + i);
                EXPECT_EQUAL(commit.calcU64("Snapshot"), anchor.commitCount + i - 1);
                EXPECT_TRUE(commit.isSet("Hash"));
                EXPECT_TRUE(commit["Hash"].empty());
                EXPECT_TRUE(commit.content.empty());
            }
            EXPECT_TRUE(content.empty());
        }

        // A newer nonblank commit does not invalidate agreement on a shorter shared prefix.
        ASSERT_TRUE(db.beginTransaction());
        ASSERT_TRUE(db.writeUnmodified("INSERT INTO agreementTest VALUES (1);"));
        ASSERT_TRUE(db.prepare());
        ASSERT_EQUAL(db.commit(), SQLITE_OK);
        peer->setCommit(anchor.commitCount + 1, anchor.hash, anchor.hashCommitID);
        SData response("SYNCHRONIZE_RESPONSE");
        node._queueSynchronize(&node, peer, db, response, true);
        EXPECT_EQUAL(response["NumCommits"], "3");
        EXPECT_FALSE(response.isSet("hashMismatchNumber"));

        // A peer cannot claim that a real transaction in the common prefix was blank, or vice versa.
        // IDs are part of the identity even if a peer advertises an identical hash at a different ID.
        const vector<SQLite::CommitState> forks = {
            {anchor.commitCount + 3, anchor.hashCommitID, "different hash"},
            {anchor.commitCount + 3, anchor.commitCount + 1, anchor.hash},
            {anchor.commitCount + 4, anchor.hashCommitID, anchor.hash},
        };
        for (const auto& fork : forks) {
            peer->reset();
            peer->setCommit(fork.commitCount, fork.hash, fork.hashCommitID);
            SData mismatch("SYNCHRONIZE_RESPONSE");
            node._queueSynchronize(&node, peer, db, mismatch, true);
            EXPECT_TRUE(mismatch.isSet("hashMismatchNumber"));
            EXPECT_FALSE(mismatch.isSet("NumCommits"));

            SData login("LOGIN");
            login["CommitCount"] = to_string(fork.commitCount);
            login["HashCommitID"] = to_string(fork.hashCommitID);
            login["Hash"] = fork.hash;
            login["Priority"] = "2";
            login["State"] = "SEARCHING";
            login["Version"] = "1.0";
            node._onMESSAGE(peer, login);
            EXPECT_TRUE(peer->forked);
            EXPECT_FALSE(peer->loggedIn);
        }

        peer->reset();
        SData ping("PING");
        ping["CommitCount"] = to_string(anchor.commitCount + 3);
        ping["HashCommitID"] = to_string(anchor.hashCommitID);
        ping["Hash"] = anchor.hash;
        node._onMESSAGE(peer, ping);
        uint64_t count, hashID;
        string hash;
        peer->getCommit(count, hash, hashID);
        EXPECT_EQUAL(count, anchor.commitCount + 3);
        EXPECT_EQUAL(hashID, anchor.hashCommitID);
        EXPECT_EQUAL(hash, anchor.hash);
    }

    void testBlankCommitFailure()
    {
        SQLite& db = dbPool->getBase();
        SQLite other(db);
        const auto before = db.getCommitState();
        for (const string mode : {"live", "sync", "subscription"}) {
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            SQLitePeer* peer = node.getPeerByName("peer1");
            const bool live = mode == "live";
            const bool subscribing = mode == "subscription";
            node._changeState(live ? SQLiteNodeState::FOLLOWING :
                subscribing ? SQLiteNodeState::SUBSCRIBING : SQLiteNodeState::SYNCHRONIZING);
            peer->loggedIn = true;
            if (live || subscribing) {
                node._leadPeer = peer;
            } else {
                node._syncPeer = peer;
            }
            db.setCommitEnabled(false);
            if (live) {
                SData transaction("TRANSACTION");
                transaction["ID"] = to_string(before.commitCount + 1);
                transaction["NewHash"] = "";
                node._handleBeginTransaction(db, peer, transaction);
                ASSERT_TRUE(node._handlePrepareTransaction(db, peer, transaction, STimeNow()));
                EXPECT_TRUE(db.isPrepared());
                EXPECT_TRUE(node._handleCommitTransaction(db, peer, before.commitCount + 1, "") == SQLite::COMMIT_DISABLED);
                node._onReplicationError(db, peer, transaction, "commit disabled");
            } else {
                SData commit("COMMIT");
                commit["CommitIndex"] = to_string(before.commitCount + 1);
                commit["Hash"] = "";
                SData response(subscribing ? "SUBSCRIPTION_APPROVED" : "SYNCHRONIZE_RESPONSE");
                response["CommitCount"] = commit["CommitIndex"];
                response["HashCommitID"] = to_string(before.hashCommitID);
                response["Hash"] = before.hash;
                response["NumCommits"] = "1";
                response.content = commit.serialize();
                node._onMESSAGE(peer, response);
                ASSERT_TRUE(SQLiteNodeTester::finishBatch(node));
                EXPECT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
            }
            EXPECT_FALSE(db.insideTransaction());
            EXPECT_FALSE(db.isPrepared());
            EXPECT_EQUAL(db.getCommitCount(), before.commitCount);
            EXPECT_EQUAL(db.getCommitState().hashCommitID, before.hashCommitID);
            EXPECT_EQUAL(db.getCommittedHash(), before.hash);
            EXPECT_FALSE(db.getCommit(before.commitCount + 1));
            db.setCommitEnabled(true);
            bool prepared = false;
            thread waiter([&]() {
                if (other.beginTransaction()) {
                    prepared = other.prepare(nullptr, nullptr, chrono::milliseconds(250), nullptr, "");
                }
                other.rollback();
            });
            waiter.join();
            EXPECT_TRUE(prepared);
        }
    }

    void testPrepareGUID()
    {
        SQLite& db = dbPool->getBase();
        const uint64_t commitCount = db.getCommitCount();
        const string committedHash = db.getCommittedHash();
        const string query = "CREATE TABLE prepareGUIDTest (id INTEGER);";
        for (const string guid : {"00000000000000000000000000aBcDeF", "00000000000000000000000000abcde0"}) {
            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.writeUnmodified(query));
            string hash;
            ASSERT_TRUE(db.prepare(nullptr, &hash, chrono::hours(24), nullptr, guid));
            const string expectedHash = guid + ":" + SToHex(SHashSHA1(guid + query));
            EXPECT_EQUAL(hash, expectedHash);
            EXPECT_EQUAL(db.getUncommittedHash(), expectedHash);
            EXPECT_EQUAL(db.getCommittedHash(), committedHash);
            EXPECT_EQUAL(db.getCommitCount(), commitCount);
            db.rollback();
            EXPECT_TRUE(db.getUncommittedHash().empty());
        }
        for (const string& guid : {string(), string(31, '0'), string(33, '0'), string(31, '0') + "g", string(32, '0') + ":" + string(40, '0')}) {
            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.writeUnmodified(query));
            EXPECT_FALSE(db.prepare(nullptr, nullptr, chrono::hours(24), nullptr, guid));
            EXPECT_TRUE(db.getUncommittedHash().empty());
            db.rollback();
        }
    }

    void testGenerateGUID()
    {
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        node._changeState(SQLiteNodeState::LEADING);
        SQLite& db = dbPool->getBase();
        SQLiteCore core(db);
        set<string> guids;
        for (const string query : {"CREATE TABLE IF NOT EXISTS generatedGUIDTest (id INTEGER);", ""}) {
            // Retry identical SQL after rollback, then commit it through the local leader path.
            for (int attempt = 0; attempt < 3; ++attempt) {
                const uint64_t commitCount = db.getCommitCount();
                const string committedHash = db.getCommittedHash();
                ASSERT_TRUE(db.beginTransaction());
                ASSERT_TRUE(db.writeUnmodified(query));
                uint64_t commitID;
                string hash;
                if (attempt == 2) {
                    ASSERT_TRUE(core.commit(node, commitID, hash, "testGenerateGUID", false) == SQLiteCore::COMMIT_RESULT::OK);
                    if (db.isExperimentalHCTree() && query.empty()) {
                        EXPECT_EQUAL(commitID, 0ull);
                        EXPECT_TRUE(hash.empty());
                        EXPECT_EQUAL(db.getCommitCount(), commitCount);
                        continue;
                    }
                } else {
                    ASSERT_TRUE(db.prepare(&commitID, &hash));
                }
                ASSERT_EQUAL(hash.size(), (size_t) 73);
                EXPECT_EQUAL(hash[32], ':');
                const string guid = hash.substr(0, 32);
                EXPECT_EQUAL(guid.find_first_not_of("0123456789ABCDEFabcdef"), string::npos);
                EXPECT_TRUE(guids.insert(guid).second);
                EXPECT_EQUAL(hash, guid + ":" + SToHex(SHashSHA1(guid + query)));
                EXPECT_EQUAL(commitID, db.isExperimentalHCTree() && attempt != 2 ? 0ull : commitCount + 1);
                if (attempt == 2) {
                    EXPECT_EQUAL(db.getCommittedHash(), hash);
                    string storedQuery, storedHash;
                    ASSERT_TRUE(db.getCommit(commitID, &storedQuery, &storedHash));
                    EXPECT_EQUAL(storedQuery, query);
                    EXPECT_EQUAL(storedHash, hash);
                } else {
                    EXPECT_EQUAL(db.getUncommittedHash(), hash);
                    EXPECT_EQUAL(db.getCommittedHash(), committedHash);
                    EXPECT_EQUAL(db.getCommitCount(), commitCount);
                    db.rollback();
                }
                EXPECT_TRUE(db.getUncommittedHash().empty());
            }
        }
    }

    void testBlankHashHistory()
    {
        const vector<string> queries = {
            "",
            "CREATE TABLE IF NOT EXISTS hashTest (value INTEGER);DELETE FROM hashTest;",
            "INSERT INTO hashTest VALUES (1);",
            "",
            "INSERT INTO hashTest VALUES (1);",
            "INSERT INTO hashTest VALUES (2);",
            "",
            "",
            "",
        };
        const vector<string> guids = {
            "", "00000000000000000000000000aBcDeF", "00000000000000000000000000abcde0", "",
            "00000000000000000000000000000001", "00000000000000000000000000000002",
            "00000000000000000000000000000003", "", "",
        };
        for (const string mode : {"live", "sync", "subscription"}) {
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            SQLite& db = dbPool->getBase();
            SQLitePeer* peer = node.getPeerByName("peer1");
            const uint64_t commitCount = db.getCommitCount();
            auto expectedState = db.getCommitState();
            vector<string> hashes;
            const bool live = mode == "live";
            const bool subscribing = mode == "subscription";
            node._changeState(live ? SQLiteNodeState::FOLLOWING :
                              subscribing ? SQLiteNodeState::SUBSCRIBING : SQLiteNodeState::SYNCHRONIZING);
            peer->loggedIn = true;
            if (live || subscribing) {
                node._leadPeer = peer;
            } else {
                node._syncPeer = peer;
            }
            SData response(subscribing ? "SUBSCRIPTION_APPROVED" : "SYNCHRONIZE_RESPONSE");
            for (size_t i = 0; i < queries.size(); ++i) {
                const string hash = guids[i].empty() ? "" :
                    guids[i] + ":" + SToHex(SHashSHA1(guids[i] + queries[i]));
                hashes.push_back(hash);
                if (!hash.empty()) {
                    expectedState.hash = hash;
                    expectedState.hashCommitID = commitCount + i + 1;
                }
                string content = queries[i];
                // Mix raw and compressed wire SQL without changing the global journal compression setting.
                if (i == 2 || i == 4 || i == 5) {
                    content.resize(ZSTD_compressBound(queries[i].size()));
                    const size_t size = ZSTD_compress(content.data(), content.size(), queries[i].data(), queries[i].size(), 3);
                    ASSERT_FALSE(ZSTD_isError(size));
                    content.resize(size);
                }
                if (live) {
                    SData transaction("TRANSACTION");
                    transaction["ID"] = to_string(commitCount + i + 1);
                    transaction["NewHash"] = hash;
                    transaction.content = content;
                    node._handleBeginTransaction(db, peer, transaction);
                    ASSERT_TRUE(node._handlePrepareTransaction(db, peer, transaction, STimeNow()));
                    EXPECT_TRUE(db.isPrepared());
                    EXPECT_EQUAL(db.getUncommittedHash(), hash);
                    ASSERT_EQUAL(node._handleCommitTransaction(db, peer, commitCount + i + 1, hash), SQLITE_OK);
                    EXPECT_EQUAL(db.getCommittedHash(), expectedState.hash);
                    EXPECT_EQUAL(db.getCommitState().hashCommitID, expectedState.hashCommitID);
                    EXPECT_FALSE(db.isPrepared());
                } else {
                    SData commit("COMMIT");
                    commit["CommitIndex"] = to_string(commitCount + i + 1);
                    commit["Hash"] = hash;
                    commit.content = content;
                    response.content += commit.serialize();
                }
            }
            if (!live) {
                response["CommitCount"] = to_string(commitCount + queries.size());
                response["Hash"] = expectedState.hash;
                response["HashCommitID"] = to_string(expectedState.hashCommitID);
                response["NumCommits"] = to_string(queries.size());
                node._onMESSAGE(peer, response);
                ASSERT_TRUE(SQLiteNodeTester::finishBatch(node));
            }
            EXPECT_TRUE(node.getState() == (live || subscribing ? SQLiteNodeState::FOLLOWING : SQLiteNodeState::WAITING));
            EXPECT_EQUAL(db.getCommitCount(), commitCount + queries.size());
            EXPECT_EQUAL(db.getCommittedHash(), expectedState.hash);
            EXPECT_EQUAL(db.getCommitState().hashCommitID, expectedState.hashCommitID);
            EXPECT_NOT_EQUAL(hashes[2], hashes[4]);
            EXPECT_FALSE(db.insideTransaction());
            EXPECT_EQUAL(db.read("SELECT COUNT(*) FROM hashTest;"), "3");
            for (size_t i = 0; i < queries.size(); ++i) {
                string query, hash;
                ASSERT_TRUE(db.getCommit(commitCount + i + 1, &query, &hash));
                EXPECT_EQUAL(query, queries[i]);
                EXPECT_EQUAL(hash, hashes[i]);
            }
        }

        const uint64_t commitCount = dbPool->getBase().getCommitCount();
        const string committedHash = dbPool->getBase().getCommittedHash();
        ASSERT_EQUAL(committedHash, guids[6] + ":" + SToHex(SHashSHA1(guids[6])));
        restartDB();
        SQLite& db = dbPool->getBase();
        EXPECT_EQUAL(db.getCommitCount(), commitCount);
        EXPECT_EQUAL(db.getCommittedHash(), committedHash);
        EXPECT_EQUAL(db.getCommitState().hashCommitID, commitCount - 2);
        const string query = "INSERT INTO hashTest VALUES (3);";
        ASSERT_TRUE(db.beginTransaction());
        ASSERT_TRUE(db.writeUnmodified(query));
        ASSERT_TRUE(db.prepare());
        const string hash = db.getUncommittedHash();
        ASSERT_EQUAL(hash.size(), (size_t) 73);
        const string guid = hash.substr(0, 32);
        EXPECT_EQUAL(hash, guid + ":" + SToHex(SHashSHA1(guid + query)));
        ASSERT_EQUAL(db.commit(), SQLITE_OK);
        string storedHash;
        ASSERT_TRUE(db.getCommit(commitCount + 1, nullptr, &storedHash));
        EXPECT_EQUAL(storedHash, hash);
        EXPECT_EQUAL(db.read("SELECT COUNT(*) FROM hashTest;"), "4");
    }

    void testGUIDHashFailures()
    {
        for (const string failure : {"guid-value", "guid-digest", "guid-query", "guid-short", "guid-long", "guid-nonhex", "guid-separator", "guid-no-separator", "legacy", "blank-query"}) {
            testReplicationFailure(failure);
        }
    }

    void testReplicationRequiresLeader()
    {
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        SQLite& db = dbPool->getBase();
        const uint64_t commitCount = db.getCommitCount();
        const string committedHash = db.getCommittedHash();
        node._changeState(SQLiteNodeState::FOLLOWING);
        node._leadPeer = node.getPeerByName("peer1");
        SQLitePeer* otherPeer = node.getPeerByName("peer2");
        otherPeer->loggedIn = true;
        // Keep outgoing messages buffered without a transport, so an unexpected RECONNECT is observable.
        auto socket = make_unique<STCPManager::Socket>(-1, STCPManager::Socket::CONNECTED);
        ASSERT_TRUE(otherPeer->setSocket(socket.get()));
        auto* peerSocket = socket.release(); // The peer owns the socket.

        SData transaction("TRANSACTION");
        transaction["CommitCount"] = to_string(commitCount + 1);
        transaction["ID"] = transaction["CommitCount"];
        transaction.content = "CREATE TABLE nonLeaderTransaction (id INTEGER);";
        const string guid = "00000000000000000000000000000001";
        transaction["NewHash"] = guid + ":" + SToHex(SHashSHA1(guid + transaction.content));
        transaction["Hash"] = transaction["NewHash"];
        node._onMESSAGE(otherPeer, transaction);

        EXPECT_TRUE(otherPeer->connected());
        EXPECT_TRUE(peerSocket->sendBufferEmpty());
        EXPECT_TRUE(node._replicateThreads.empty());
        EXPECT_TRUE(node._replicateQueue.empty());
        EXPECT_FALSE(db.insideTransaction());
        EXPECT_EQUAL(db.getCommitCount(), commitCount);
        EXPECT_EQUAL(db.getCommittedHash(), committedHash);
        EXPECT_EQUAL(db.read("SELECT COUNT(*) FROM sqlite_master WHERE name = 'nonLeaderTransaction';"), "0");
    }

    void testSynchronizationRequests()
    {
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        auto* peer = node.getPeerByName("peer1");
        auto* socket = new STCPManager::Socket(-1, STCPManager::Socket::CONNECTED);
        ASSERT_TRUE(peer->setSocket(socket));
        peer->loggedIn = true;
        node._syncPeer = peer;
        node._changeState(SQLiteNodeState::SYNCHRONIZING);
        socket->setSendBuffer("");
        const auto first = node.getCommitCount() + 1;
        SData commit("COMMIT");
        commit["CommitIndex"] = to_string(first);
        commit["Hash"] = "";
        auto response = node._addPeerHeaders(SData("SYNCHRONIZE_RESPONSE"));
        response["NumCommits"] = "1";
        response["CommitCount"] = to_string(first + 1);
        response.content = commit.serialize();
        node._onMESSAGE(peer, response);
        EXPECT_TRUE(socket->sendBufferEmpty());
        node._stateTimeout = 0;
        ASSERT_TRUE(SQLiteNodeTester::finishBatch(node));
        EXPECT_TRUE(node.getState() == SQLiteNodeState::SYNCHRONIZING);
        EXPECT_TRUE(node._stateTimeout > STimeNow());
        SData request;
        const string wire = socket->sendBufferCopy();
        ASSERT_EQUAL(request.deserialize(wire), static_cast<int>(wire.size()));
        EXPECT_EQUAL(request.methodLine, "SYNCHRONIZE");
        EXPECT_EQUAL(request.calcU64("CommitCount"), first);

        // The next response is still subject to the network timeout.
        node._stateTimeout = 0;
        EXPECT_TRUE(node.update());
        EXPECT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
        EXPECT_FALSE(peer->loggedIn);
        peer->reset();
        peer->loggedIn = true;
        node._syncPeer = peer;
        node._changeState(SQLiteNodeState::SYNCHRONIZING);
        auto empty = node._addPeerHeaders(SData("SYNCHRONIZE_RESPONSE"));
        empty["NumCommits"] = "0";
        node._onMESSAGE(peer, empty);
        EXPECT_TRUE(node.update());
        EXPECT_TRUE(node.getState() == SQLiteNodeState::WAITING);

        node._leadPeer = peer;
        node._changeState(SQLiteNodeState::SUBSCRIBING);
        node._stateTimeout = 0;
        EXPECT_TRUE(node.update());
        EXPECT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
        EXPECT_FALSE(peer->loggedIn);
    }

    void testInterruptedSubscription()
    {
        for (const string reason : {"disconnect", "socket error", "reconnect", "standdown", "duplicate approval", "invalid transaction", "plugin error", "shutdown"}) {
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            auto* leader = node.getPeerByName("peer1");
            auto* other = node.getPeerByName("peer2");
            other->loggedIn = true;
            leader->loggedIn = true;
            leader->state = SQLiteNodeState::LEADING;
            node._leadPeer = leader;
            node._changeState(SQLiteNodeState::SUBSCRIBING);
            const auto before = node.getCommitCount();
            auto approval = node._addPeerHeaders(SData("SUBSCRIPTION_APPROVED"));
            approval["NumCommits"] = "0";
            auto live = node._addPeerHeaders(SData("TRANSACTION"));
            live["ID"] = to_string(before + 1);
            live.content = "CREATE TABLE IF NOT EXISTS lastLiveCommit (id INTEGER PRIMARY KEY);";
            const string guid = SToHex(before, 32);
            live["NewHash"] = guid + ":" + SToHex(SHashSHA1(guid + live.content));
            live["CommitCount"] = live["HashCommitID"] = live["ID"];
            live["Hash"] = live["NewHash"];
            node._onMESSAGE(leader, live);
            node._onMESSAGE(leader, approval);
            node._onMESSAGE(other, live);
            EXPECT_TRUE(node._replicateQueue.empty());
            node._onMESSAGE(leader, live);
            {
                lock_guard lock(node._replicateMutex);
                EXPECT_TRUE(node._replicateQueue.contains(before + 1));
                EXPECT_TRUE(node._nextReplication() == node._replicateQueue.end());
            }

            // Interrupt an approval that's ready to complete, before the sync loop advances.
            if (reason == "disconnect") {
                leader->reset();
                node._onDisconnect(leader);
            } else if (reason == "socket error" || reason == "reconnect") {
                SData reconnect("RECONNECT");
                reconnect["CommitCount"] = reconnect["HashCommitID"] = live["ID"];
                reconnect["Hash"] = live["NewHash"];
                if (reason == "socket error") {
                    reconnect["Reason"] = reason;
                }
                node._onMESSAGE(leader, reconnect);
                EXPECT_FALSE(leader->loggedIn);
            } else if (reason == "standdown") {
                leader->state = SQLiteNodeState::STANDINGDOWN;
                auto state = node._addPeerHeaders(SData("STATE"));
                state["State"] = "SEARCHING";
                state["Priority"] = "2";
                node._onMESSAGE(leader, state);
            } else if (reason == "duplicate approval") {
                node._onMESSAGE(leader, approval);
            } else if (reason == "invalid transaction") {
                live["Snapshot"] = live["ID"];
                node._onMESSAGE(leader, live);
            } else if (reason == "plugin error") {
                server.failNextFollow = true;
                EXPECT_TRUE(node.update());
            } else {
                node.beginShutdown();
                EXPECT_FALSE(node.update());
            }
            ASSERT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
            EXPECT_TRUE(node._replicateQueue.empty());
            EXPECT_TRUE(node._replicateThreads.empty());
            // After losing the leader, this may be the only surviving copy of its last commit.
            const bool drainLive = reason == "disconnect" || reason == "socket error" || reason == "standdown";
            const auto after = before + (drainLive ? 1 : 0);
            EXPECT_EQUAL(node.getCommitCount(), after);
            if (drainLive) {
                EXPECT_EQUAL(dbPool->getBase().getCommittedHash(), live["NewHash"]);
            }
            if (reason == "shutdown") {
                EXPECT_TRUE(node.shutdownComplete());
                continue;
            }

            // Even with the same peer and commit count, a late wakeup can't approve a new session.
            leader->loggedIn = true;
            leader->state = SQLiteNodeState::LEADING;
            node._leadPeer = leader;
            node._changeState(SQLiteNodeState::SUBSCRIBING);
            node.notifyCommit();
            EXPECT_FALSE(node.update());
            EXPECT_TRUE(node.getState() == SQLiteNodeState::SUBSCRIBING);
            auto retry = node._addPeerHeaders(SData("SUBSCRIPTION_APPROVED"));
            retry["NumCommits"] = "0";
            node._onMESSAGE(leader, retry);
            EXPECT_TRUE(node.update());
            EXPECT_TRUE(node.getState() == SQLiteNodeState::FOLLOWING);
            EXPECT_EQUAL(node.getCommitCount(), after);
        }
    }

    void testReconnectDuringReplay()
    {
        for (const bool subscribing : {false, true}) {
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "2.0");
            auto* peer = node.getPeerByName("peer1");
            peer->loggedIn = true;
            peer->version = "1.0";
            peer->state = SQLiteNodeState::LEADING;
            node._changeState(SQLiteNodeState::WAITING);
            if (subscribing) {
                node._leadPeer = peer;
                node._changeState(SQLiteNodeState::SUBSCRIBING);
            } else {
                node._changeState(SQLiteNodeState::SEARCHING);
                node._syncPeer = peer;
                node._changeState(SQLiteNodeState::SYNCHRONIZING);
            }

            // An empty batch is ready to finish on the next update().
            const auto before = node.getCommitCount();
            auto batch = node._addPeerHeaders(SData(subscribing ? "SUBSCRIPTION_APPROVED" : "SYNCHRONIZE_RESPONSE"));
            batch["NumCommits"] = "0";
            node._onMESSAGE(peer, batch);
            ASSERT_TRUE(node._pendingSynchronization.has_value());
            if (subscribing) {
                auto live = node._addPeerHeaders(SData("TRANSACTION"));
                live["ID"] = live["CommitCount"] = to_string(before + 1);
                live["NewHash"] = "";
                node._onMESSAGE(peer, live);
            }

            // The first peer on our version triggers a reconnect before we get the socket close callback.
            auto login = node._addPeerHeaders(SData("LOGIN"));
            login["Version"] = "2.0";
            login["Priority"] = "2";
            login["State"] = "SEARCHING";
            node._onMESSAGE(node.getPeerByName("peer2"), login);
            EXPECT_FALSE(peer->loggedIn);
            EXPECT_FALSE(node._pendingSynchronization.has_value());
            node.update();
            EXPECT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
            EXPECT_EQUAL(node.getCommitCount(), before + (subscribing ? 1 : 0));
        }
    }

    void testCommandPortReopensAfterReplay()
    {
        TestServer testServer;
        SQLiteNode node(testServer, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        auto* leader = node.getPeerByName("peer1");
        leader->loggedIn = true;
        leader->state = SQLiteNodeState::LEADING;
        node._leadPeer = leader;
        node._changeState(SQLiteNodeState::SUBSCRIBING);
        const auto before = node.getCommitCount();
        auto approval = node._addPeerHeaders(SData("SUBSCRIPTION_APPROVED"));
        approval["NumCommits"] = "0";
        node._onMESSAGE(leader, approval);
        auto live = node._addPeerHeaders(SData("TRANSACTION"));
        live["ID"] = to_string(before + 1);
        live["NewHash"] = "";
        live["CommitCount"] = to_string(before + 12'500);
        node._onMESSAGE(leader, live);
        ASSERT_EQUAL(testServer.commandPortBlockReasons, list<string>{"COMMITS_LAGGING_BEHIND"});

        // Set up the last step of catch-up. At exactly 1,000 behind we must still be blocked.
        leader->setCommit(before + 1'000, live["Hash"], live.calcU64("HashCommitID"));
        ASSERT_TRUE(node.update());
        ASSERT_TRUE(node.getState() == SQLiteNodeState::FOLLOWING);
        EXPECT_TRUE(testServer.commandPortUnblockReasons.empty());
        {
            unique_lock lock(node._replicateMutex);
            ASSERT_TRUE(node._replicateCV.wait_for(lock, 5s, [&]() {
                return node.getCommitCount() == before + 1;
            }));
        }
        // The worker's progress alone must clear the block, even if the leader goes quiet.
        node.update();
        node.update();
        ASSERT_EQUAL(testServer.commandPortUnblockReasons, list<string>{"COMMITS_LAGGING_BEHIND"});

        // If we fall behind again, only the selected leader's count matters.
        auto state = node._addPeerHeaders(SData("STATE"));
        state["State"] = "LEADING";
        state["Priority"] = "2";
        state["CommitCount"] = to_string(node.getCommitCount() + 12'500);
        node._onMESSAGE(leader, state);
        EXPECT_TRUE(node._blockedCommandPortForBeingBehind);
        auto* other = node.getPeerByName("peer2");
        other->loggedIn = true;
        node._onMESSAGE(other, node._addPeerHeaders(SData("FOLLOWER_STATUS")));
        node.update();
        EXPECT_EQUAL(testServer.commandPortUnblockReasons, list<string>{"COMMITS_LAGGING_BEHIND"});
        leader->reset();
        node._onDisconnect(leader);
        node.update();
        EXPECT_TRUE(node.getState() == SQLiteNodeState::SEARCHING);
        EXPECT_TRUE(node._blockedCommandPortForBeingBehind);
        EXPECT_EQUAL(testServer.commandPortUnblockReasons, list<string>{"COMMITS_LAGGING_BEHIND"});

        // Keep the block until we're less than 1,000 commits behind the new leader.
        other->state = SQLiteNodeState::LEADING;
        other->setCommit(node.getCommitCount() + 1'000, state["Hash"], state.calcU64("HashCommitID"));
        node._leadPeer = other;
        node._changeState(SQLiteNodeState::SUBSCRIBING);
        node.update();
        EXPECT_TRUE(node._blockedCommandPortForBeingBehind);
        other->setCommit(node.getCommitCount() + 999, state["Hash"], state.calcU64("HashCommitID"));
        node.update();
        EXPECT_FALSE(node._blockedCommandPortForBeingBehind);

        // Becoming leader also clears the block, even though there's no peer to compare against.
        node._onMESSAGE(other, state);
        EXPECT_TRUE(node._blockedCommandPortForBeingBehind);
        other->reset();
        node._onDisconnect(other);
        EXPECT_TRUE(node._blockedCommandPortForBeingBehind);
        node._changeState(SQLiteNodeState::LEADING);
        node.update();
        EXPECT_FALSE(node._blockedCommandPortForBeingBehind);
    }

    void testCommitWakeupCoalescing()
    {
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        auto* leader = node.getPeerByName("peer1");
        leader->loggedIn = true;
        leader->state = SQLiteNodeState::LEADING;
        node._leadPeer = leader;
        node._changeState(SQLiteNodeState::SUBSCRIBING);

        const auto before = node.getCommitCount();
        constexpr uint64_t batchSize = 64;
        auto approval = node._addPeerHeaders(SData("SUBSCRIPTION_APPROVED"));
        approval["CommitCount"] = to_string(before + batchSize);
        approval["NumCommits"] = to_string(batchSize);
        for (uint64_t i = 1; i <= batchSize; ++i) {
            SData commit("COMMIT");
            commit["CommitIndex"] = to_string(before + i);
            commit["Hash"] = "";
            approval.content += commit.serialize();
        }
        node._onMESSAGE(leader, approval);

        // The sync thread can't read the pipe while joining workers. Keep the batch small enough that
        // even one wakeup per commit fails the assertion without blocking the test on a full pipe.
        const auto workers = node._replicateThreads.size();
        node._stopReplication();
        EXPECT_EQUAL(node.getCommitCount(), before + batchSize);
        const auto wakeups = node._commitsToSend.size();
        EXPECT_TRUE(wakeups > 0);
        EXPECT_TRUE(wakeups <= workers);

        // Direct callers, including leader commits, share the pending wakeup.
        node.notifyCommit();
        EXPECT_EQUAL(node._commitsToSend.size(), wakeups);
    }

    void testReplicationShutdownDeadline()
    {
        SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
        EXPECT_TRUE(node._replicateThreadShouldExitTime.load() == chrono::steady_clock::time_point{});

        const SQLite::CommitID commitID = dbPool->getBase().getCommitCount() + 1;
        {
            lock_guard<mutex> lock(node._replicateMutex);
            node._replicateQueue.try_emplace(commitID, nullptr, SData{});
            node._replicationDependencies.emplace(commitID - 1, commitID);
            EXPECT_TRUE(node._nextReplication() != node._replicateQueue.end());

            node._replicateThreadShouldExitTime.store(chrono::steady_clock::now() + chrono::seconds(10));
            EXPECT_TRUE(node._nextReplication() != node._replicateQueue.end());

            node._replicateThreadShouldExitTime.store(chrono::steady_clock::now() - chrono::seconds(1));
            EXPECT_TRUE(node._nextReplication() == node._replicateQueue.end());

            node._replicateQueue.clear();
            node._replicationDependencies.clear();
        }

        node._stopReplication();
        EXPECT_TRUE(node._replicateThreadShouldExitTime.load() == chrono::steady_clock::time_point{});
    }

    void testReplicationHandleLifetime()
    {
        for (bool fail : {false, true}) {
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            node._changeState(SQLiteNodeState::SYNCHRONIZING);
            SQLite* replicationDB;
            {
                SQLiteScopedHandle handle(*dbPool, dbPool->getIndex());
                replicationDB = &handle.db();
            }

            // Use one worker so the next available handle identifies its reservation in either journal mode.
            node._replicateThreads.emplace_back(&SQLiteNode::_replicate, &node, 0);
            const auto commitCount = dbPool->getBase().getCommitCount();
            SData transaction("TRANSACTION");
            transaction["ID"] = to_string(commitCount + 1);
            transaction["NewHash"] = fail ? string(32, '0') + ":" + string(40, '0') : "";
            node._enqueueReplication(node.getPeerByName("peer1"), move(transaction));
            {
                unique_lock<mutex> lock(node._replicateMutex);
                ASSERT_TRUE(node._replicateCV.wait_for(lock, chrono::seconds(5), [&]() {
                    return node._replicateQueue.empty() && node._inFlightCommitIDs.empty();
                }));
                EXPECT_TRUE(node._replicationError.empty() == !fail);
            }
            EXPECT_EQUAL(dbPool->getBase().getCommitCount(), commitCount + (fail ? 0 : 1));
            if (!fail) {
                SQLiteScopedHandle spare(*dbPool, dbPool->getIndex());
                EXPECT_TRUE(&spare.db() != replicationDB);
            }

            node._stopReplication();
            SQLiteScopedHandle returned(*dbPool, dbPool->getIndex());
            EXPECT_TRUE(&returned.db() == replicationDB);
            EXPECT_FALSE(returned.db().insideTransaction());

            // A returned handle must not keep observing the node's abort flag.
            node._replicateAbort = true;
            const int result = sqlite3_exec(returned.db().getDBHandle(),
                "WITH RECURSIVE counts(n) AS (VALUES(1) UNION ALL SELECT n + 1 FROM counts WHERE n < 1000) "
                "SELECT SUM(n) FROM counts;", nullptr, nullptr, nullptr);
            node._replicateAbort = false;
            EXPECT_EQUAL(result, SQLITE_OK);
        }
    }

    void testReplicationFailure(const string& failure)
    {
        for (const string mode : {"sync", "subscription", "live"}) {
            const bool live = mode == "live";
            const bool subscribing = mode == "subscription";
            SQLiteNode node(server, dbPool, "test", "", peerList, configuredPriority, maxOutstandingWALFrames, 1000000000, "1.0");
            SQLite& db = dbPool->getBase();
            SQLite other(db);
            SQLitePeer* peer = node.getPeerByName("peer1");

            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.write("CREATE TABLE IF NOT EXISTS syncTest (id INTEGER PRIMARY KEY);"));
            ASSERT_TRUE(db.write("DELETE FROM syncTest;"));
            ASSERT_TRUE(db.prepare());
            ASSERT_EQUAL(db.commit(), SQLITE_OK);
            const uint64_t commitCount = db.getCommitCount();
            const string committedHash = db.getCommittedHash();

            // Prepare a valid wire payload without advancing the receiver's committed state.
            const string query = "INSERT INTO syncTest VALUES (1);";
            const string guid = "00000000000000000000000000aBcDeF";
            const string expectedHash = guid + ":" + SToHex(SHashSHA1(guid + query));
            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.writeUnmodified(query));
            string hash;
            ASSERT_TRUE(db.prepare(nullptr, &hash, chrono::hours(24), nullptr, guid));
            EXPECT_EQUAL(hash, expectedHash);
            SData commit("COMMIT");
            commit["CommitIndex"] = to_string(commitCount + 1);
            commit["Hash"] = hash;
            commit.content = db.getUncommittedQuery();
            db.rollback();
            const SData validCommit = commit;

            SData response(subscribing ? "SUBSCRIPTION_APPROVED" : "SYNCHRONIZE_RESPONSE");
            response["CommitCount"] = commit["CommitIndex"];
            response["Hash"] = hash;
            response["NumCommits"] = "1";
            response.content = commit.serialize();

            const SQLiteNodeState state = live ? SQLiteNodeState::FOLLOWING :
                subscribing ? SQLiteNodeState::SUBSCRIBING : SQLiteNodeState::SYNCHRONIZING;
            node._changeState(state);
            peer->loggedIn = true;
            if (live || subscribing) {
                node._leadPeer = peer;
            } else {
                node._syncPeer = peer;
            }
            if (failure == "commit") {
                db.setCommitEnabled(false);
            } else if (failure == "write") {
                commit.content = query + "INSERT INTO missingSyncTable VALUES (1);";
            } else if (failure == "constraint") {
                commit.content = query + query;
            } else if (failure == "guid-value") {
                commit["Hash"][0] = '1';
            } else if (failure == "guid-digest") {
                commit["Hash"].back() = hash.back() == '0' ? '1' : '0';
            } else if (failure == "guid-query") {
                commit.content = "INSERT INTO syncTest VALUES (2);";
            } else if (failure == "guid-separator") {
                commit["Hash"][31] = ':';
                commit["Hash"][32] = '0';
            } else if (failure == "guid-no-separator") {
                commit["Hash"].erase(32, 1);
            } else if (failure == "legacy") {
                commit["Hash"] = SToHex(SHashSHA1(committedHash + query));
            } else if (failure == "blank-query") {
                commit["Hash"].clear();
            } else if (failure == "guid-short" || failure == "guid-long" || failure == "guid-nonhex") {
                const string invalidGUID = failure == "guid-short" ? guid.substr(1) :
                    failure == "guid-long" ? guid + "0" : guid.substr(0, 31) + "g";
                // The digest is correct for this invalid GUID, so rejection must not rely on a hash mismatch alone.
                commit["Hash"] = invalidGUID + ":" + SToHex(SHashSHA1(invalidGUID + query));
            } else {
                commit["Hash"].back() = hash.back() == '0' ? '1' : '0';
            }
            string replicationError;
            auto receive = [&](const SData& incoming) {
                if (!live) {
                    SData incomingResponse = response;
                    incomingResponse.content = incoming.serialize();
                    node._onMESSAGE(peer, incomingResponse);
                    EXPECT_TRUE(SQLiteNodeTester::finishBatch(node));
                    return;
                }
                SData transaction("TRANSACTION");
                transaction["ID"] = incoming["CommitIndex"];
                transaction["NewHash"] = incoming["Hash"];
                transaction.content = incoming.content;
                try {
                    node._handleBeginTransaction(db, peer, transaction);
                    if (!node._handlePrepareTransaction(db, peer, transaction, STimeNow())) {
                        STHROW("prepare failed");
                    }
                    if (node._handleCommitTransaction(db, peer, transaction.calcU64("ID"), transaction["NewHash"]) != SQLITE_OK) {
                        STHROW("commit failed");
                    }
                } catch (const exception& e) {
                    // Exercise the same cleanup as the replication worker, without starting an asynchronous thread.
                    replicationError = e.what();
                    node._onReplicationError(db, peer, transaction, e.what());
                }
            };
            receive(commit);

            if (live && failure != "blank-query") {
                EXPECT_TRUE(db.getLastTransactionType() == (db.isExperimentalHCTree() ?
                    SQLite::TRANSACTION_TYPE::SHARED : SQLite::TRANSACTION_TYPE::EXCLUSIVE));
            }
            EXPECT_TRUE(node.getState() == (live ? SQLiteNodeState::FOLLOWING : SQLiteNodeState::SEARCHING));
            if (live && (failure == "hash" || failure == "guid-value" || failure == "guid-digest" || failure == "guid-query")) {
                EXPECT_TRUE(SContains(replicationError, "hash mismatch:"));
            }
            if (!live) {
                EXPECT_EQUAL(node._syncPeer, nullptr);
                EXPECT_EQUAL(node._leadPeer.load(), nullptr);
                EXPECT_FALSE(peer->loggedIn);
            }
            EXPECT_FALSE(db.insideTransaction());
            EXPECT_TRUE(sqlite3_get_autocommit(db.getDBHandle()));
            EXPECT_TRUE(db.getUncommittedHash().empty());
            EXPECT_TRUE(db.getUncommittedQuery().empty());
            EXPECT_EQUAL(db.getCommitCount(), commitCount);
            EXPECT_EQUAL(db.getCommittedHash(), committedHash);

            // Another writer must be able to prepare on a separate handle.
            bool prepared = false;
            thread waiter([&]() {
                if (other.beginTransaction()) {
                    prepared = other.prepare(nullptr, nullptr, chrono::milliseconds(250));
                }
                other.rollback();
            });
            waiter.join();
            EXPECT_TRUE(prepared);
            ASSERT_FALSE(db.insideTransaction());
            EXPECT_EQUAL(db.read("SELECT COUNT(*) FROM syncTest;"), "0");

            // Retry the valid response on the same handle without any test-side rollback.
            db.setCommitEnabled(true);
            node._changeState(state);
            peer->loggedIn = true;
            if (live || subscribing) {
                node._leadPeer = peer;
            } else {
                node._syncPeer = peer;
            }
            receive(validCommit);
            EXPECT_TRUE(node.getState() == (live || subscribing ? SQLiteNodeState::FOLLOWING : SQLiteNodeState::WAITING));
            EXPECT_EQUAL(db.getCommitCount(), commitCount + 1);
            EXPECT_EQUAL(db.getCommittedHash(), hash);
            EXPECT_FALSE(db.insideTransaction());
            EXPECT_TRUE(db.getUncommittedHash().empty());
            EXPECT_EQUAL(db.read("SELECT COUNT(*) FROM syncTest;"), "1");
            string storedHash;
            ASSERT_TRUE(db.getCommit(commitCount + 1, nullptr, &storedHash));
            EXPECT_EQUAL(storedHash, hash);
        }
    }
} __SQLiteNodeTest;

struct SQLiteNodeJournalRollbackTest : tpunit::TestFixture
{
    SQLiteNodeJournalRollbackTest() : tpunit::TestFixture("SQLiteNodeJournalRollback",
                                                          TEST(SQLiteNodeJournalRollbackTest::testFollowerJournalRollback))
    {
    }

    void testFollowerJournalRollback()
    {
        // Experimental mode is process-wide, so isolate it from concurrently running fixtures.
        if (!getenv("BEDROCK_TEST_JOURNAL_ROLLBACK")) {
            ASSERT_EQUAL(system(("BEDROCK_TEST_JOURNAL_ROLLBACK=1 /proc/" + to_string(getpid()) +
                "/exe -only SQLiteNodeJournalRollback -useNewOutput false").c_str()), 0);
            return;
        }
        SQLite::hctreeExperimentalMode = true;
        for (const bool parallel : {false, true}) {
            SQLite::parallelCommits = parallel;
            checkFollowerJournalGap(parallel);
        }
    }

    void checkFollowerJournalGap(bool parallel)
    {
        BedrockTester files({}, {}, 0, 0, 0, false);
        auto pool = make_shared<SQLitePool>(0, files.getArg("-db"), 1000, 5000, 0, 0, true);
        SQLite& db = pool->getBase();
        TestServer server;
        atomic<int> priority{1};
        atomic<uint64_t> maxWALFrames{0};
        SQLiteNode follower(server, pool, "follower", "", "localhost:15555?nodeName=leader", priority, maxWALFrames, 1000000000, "1.0");
        SQLitePeer* leader = follower.getPeerByName("leader");
        follower._changeState(SQLiteNodeState::FOLLOWING);
        follower._leadPeer = leader;
        leader->loggedIn = true;
        const uint64_t commitCount = db.getCommitCount();

        // Send a blank commit beyond a missing ID through the follower's message handler.
        SData transaction("TRANSACTION");
        transaction["ID"] = to_string(commitCount + 2);
        transaction["Snapshot"] = to_string(commitCount);
        transaction["CommitCount"] = to_string(commitCount);
        transaction["Hash"] = "";
        transaction["NewHash"] = "";
        follower._onMESSAGE(leader, transaction);
        if (!parallel) {
            {
                lock_guard lock(follower._replicateMutex);
                EXPECT_EQUAL(follower._replicateThreads.size(), 1);
                EXPECT_TRUE(follower._replicateQueue.contains(commitCount + 2));
                EXPECT_TRUE(follower._nextReplication() == follower._replicateQueue.end());
                EXPECT_TRUE(follower._inFlightCommitIDs.empty());
                EXPECT_FALSE(db.getCommit(commitCount + 2));
            }
            transaction["ID"] = to_string(commitCount + 1);
            transaction["CommitCount"] = to_string(commitCount + 2);
            follower._onMESSAGE(leader, transaction);
            unique_lock lock(follower._replicateMutex);
            ASSERT_TRUE(follower._replicateCV.wait_for(lock, 5s, [&]() {
                return follower._replicateQueue.empty();
            }));
            EXPECT_EQUAL(db.getCommitCount(), commitCount + 2);
            EXPECT_EQUAL(db.read("SELECT snapshot FROM hct_journal WHERE cid = " + SQ(commitCount + 2)), to_string(commitCount));
            return;
        }
        {
            unique_lock<mutex> lock(follower._replicateMutex);
            ASSERT_TRUE(follower._replicateCV.wait_for(lock, chrono::seconds(5), [&]() {
                return follower._replicationDependencies.empty() && follower._inFlightCommitIDs.empty();
            }));
            ASSERT_TRUE(follower._replicationError.empty());
        }
        ASSERT_FALSE(db.getCommit(commitCount + 1));
        ASSERT_TRUE(db.getCommit(commitCount + 2));
        EXPECT_EQUAL(db.read("SELECT snapshot FROM hct_journal WHERE cid = " + SQ(commitCount + 2)), to_string(commitCount));

        // Losing the leader makes the follower stop following and discard the journal tail.
        follower._onDisconnect(leader);
        EXPECT_TRUE(follower.getState() == SQLiteNodeState::SEARCHING);
        EXPECT_TRUE(db.getCommit(commitCount));
        EXPECT_FALSE(db.getCommit(commitCount + 2));
        EXPECT_EQUAL(db.read("SELECT MAX(cid) FROM hct_journal;"), to_string(commitCount));
    }
} __SQLiteNodeJournalRollbackTest;

struct SQLiteNodeBroadcastTest : tpunit::TestFixture
{
    SQLiteNodeBroadcastTest() : tpunit::TestFixture("SQLiteNodeBroadcast", TEST(SQLiteNodeBroadcastTest::subscribeWithGap))
    {
    }

    static vector<SData> takeMessages(STCPManager::Socket& socket)
    {
        string wire = socket.sendBufferCopy();
        socket.setSendBuffer("");
        vector<SData> messages;
        while (!wire.empty()) {
            SData message;
            const auto size = message.deserialize(wire);
            SASSERT(size > 0);
            wire.erase(0, size);
            messages.push_back(move(message));
        }
        return messages;
    }

    void subscribeWithGap()
    {
        if (!getenv("BEDROCK_TEST_BROADCAST")) {
            ASSERT_EQUAL(system(("BEDROCK_TEST_BROADCAST=1 /proc/" + to_string(getpid()) +
                "/exe -only SQLiteNodeBroadcast -useNewOutput false").c_str()), 0);
            return;
        }
        SQLite::hctreeExperimentalMode = true;
        SQLite::parallelCommits = true;
        BedrockTester sourceFiles({}, {}, 0, 0, 0, false), followerFiles({}, {}, 0, 0, 0, false);
        auto sourcePool = make_shared<SQLitePool>(0, sourceFiles.getArg("-db"), 1000, 5000, 0, 0, true);
        auto walPool = make_shared<SQLitePool>(0, followerFiles.getArg("-db"), 1000, 5000, 0, 0, false);
        TestServer server;
        atomic<int> priority{1};
        atomic<uint64_t> maxFrames{0};
        const string peers = "localhost:15555?nodeName=wal,localhost:16666?nodeName=joiner,localhost:18888?nodeName=stalled";
        SQLiteNode source(server, sourcePool, "source", "", peers, priority, maxFrames, 1000000000, "1.0");
        SQLiteNode wal(server, walPool, "wal", "", "localhost:17777?nodeName=source", priority, maxFrames, 1000000000, "1.0");
        source._changeState(SQLiteNodeState::LEADING);
        wal._changeState(SQLiteNodeState::SUBSCRIBING);
        auto* leader = wal.getPeerByName("source");
        leader->loggedIn = true;
        wal._leadPeer = leader;
        SQLite& replica = walPool->getBase();
        auto* existing = source.getPeerByName("wal");
        auto* joining = source.getPeerByName("joiner");
        auto attach = [](SQLitePeer* peer) {
            auto* socket = new STCPManager::Socket(-1, STCPManager::Socket::CONNECTED);
            SASSERT(peer->setSocket(socket));
            peer->loggedIn = true;
            return socket;
        };
        auto* existingSocket = attach(existing);
        auto* joiningSocket = attach(joining);
        auto write = [](SQLite& db, const string& sql) {
            SASSERT(db.beginTransaction());
            SASSERT(db.writeUnmodified(sql));
            SASSERT(db.prepare());
            return db.commit();
        };
        SQLite& db = sourcePool->getBase();
        SData subscribe = wal._addPeerHeaders(SData("SUBSCRIBE"));
        ASSERT_EQUAL(write(db, "CREATE TABLE broadcast (v INTEGER PRIMARY KEY);"), SQLITE_OK);
        source._sendOutstandingTransactions();
        source._onMESSAGE(existing, subscribe);
        auto messages = takeMessages(*existingSocket);
        ASSERT_EQUAL(messages.size(), 1ul);
        wal._onMESSAGE(leader, messages.front());
        ASSERT_TRUE(SQLiteNodeTester::finishBatch(wal));
        ASSERT_TRUE(wal.getState() == SQLiteNodeState::FOLLOWING);
        const auto base = db.getCommitCount();
        ASSERT_EQUAL(replica.getCommitCount(), base);

        CommitPause pause;
        auto first = async(launch::async, [&]() {
            SQLite writer(db);
            sqlite3_trace_v2(writer.getDBHandle(), SQLITE_TRACE_PROFILE, CommitPause::trace, &pause);
            return write(writer, "INSERT INTO broadcast VALUES (1);");
        });
        ASSERT_TRUE(pause.atCommit.get_future().wait_for(5s) == future_status::ready);
        ASSERT_EQUAL(write(db, "INSERT INTO broadcast VALUES (2);"), SQLITE_OK);
        source._sendOutstandingTransactions();
        messages = takeMessages(*existingSocket);
        ASSERT_EQUAL(messages.size(), 1ul);
        ASSERT_EQUAL(messages.front().calcU64("ID"), base + 2);
        EXPECT_EQUAL(messages.front().calcU64("CommitCount"), base);
        wal._onMESSAGE(leader, messages.front());
        EXPECT_EQUAL(replica.getCommitCount(), base);

        source._onMESSAGE(joining, subscribe);

        // Fill a second joiner's buffer so the next live commit exceeds its limit while the gap is open.
        auto* stalled = source.getPeerByName("stalled");
        auto* stalledSocket = attach(stalled);
        source._onMESSAGE(stalled, subscribe);
        ASSERT_TRUE(source._pendingSubscriptions.contains(stalled));
        source._pendingSubscriptions.at(stalled).live.resize(SQLiteNode::MAX_REPLICATION_AHEAD);
        ASSERT_EQUAL(write(db, "INSERT INTO broadcast VALUES (3);"), SQLITE_OK);
        source._sendOutstandingTransactions();
        EXPECT_FALSE(stalled->loggedIn);
        EXPECT_FALSE(stalled->connected());
        EXPECT_FALSE(stalled->subscribed);
        EXPECT_FALSE(source._pendingSubscriptions.contains(stalled));
        EXPECT_TRUE(joiningSocket->sendBufferEmpty());
        EXPECT_FALSE(joining->subscribed);
        pause.resume.set_value();
        ASSERT_EQUAL(first.get(), SQLITE_OK);
        EXPECT_FALSE(pause.timedOut);
        source._sendOutstandingTransactions();
        EXPECT_TRUE(stalledSocket->sendBufferEmpty());
        EXPECT_FALSE(stalled->subscribed);

        messages = takeMessages(*joiningSocket);
        ASSERT_EQUAL(messages.size(), 2ul);
        EXPECT_EQUAL(messages[0].methodLine, "SUBSCRIPTION_APPROVED");
        EXPECT_EQUAL(messages[0].calcU64("NumCommits"), base + 2 - subscribe.calcU64("CommitCount"));
        SData entry;
        for (auto cid = subscribe.calcU64("CommitCount") + 1; cid <= base + 2; ++cid) {
            const auto size = entry.deserialize(messages[0].content);
            ASSERT_TRUE(size > 0);
            EXPECT_EQUAL(entry.calcU64("CommitIndex"), cid);
            messages[0].content.erase(0, size);
        }
        EXPECT_TRUE(messages[0].content.empty());
        EXPECT_EQUAL(messages[1].methodLine, "TRANSACTION");
        EXPECT_EQUAL(messages[1].calcU64("ID"), base + 3);
        EXPECT_TRUE(joining->subscribed);

        // The joiner drained the approval but lost the connection before applying the buffered live transaction.
        source._onDisconnect(joining);
        joining->reset();
        joiningSocket = attach(joining);
        uint64_t hashID;
        string hash;
        db.getLastNonBlankCommit(base + 2, hashID, hash);
        subscribe["CommitCount"] = to_string(base + 2);
        subscribe["HashCommitID"] = to_string(hashID);
        subscribe["Hash"] = hash;
        source._onMESSAGE(joining, subscribe);
        messages = takeMessages(*joiningSocket);
        ASSERT_EQUAL(messages.size(), 1ul);
        EXPECT_EQUAL(messages[0].methodLine, "SUBSCRIPTION_APPROVED");
        EXPECT_EQUAL(messages[0].calcU64("NumCommits"), 1ull);
        ASSERT_GREATER_THAN(entry.deserialize(messages[0].content), 0);
        EXPECT_EQUAL(entry.calcU64("CommitIndex"), base + 3);

        messages = takeMessages(*existingSocket);
        ASSERT_EQUAL(messages.size(), 2ul);
        EXPECT_EQUAL(messages[0].calcU64("ID"), base + 3);
        EXPECT_EQUAL(messages[1].calcU64("ID"), base + 1);
        for (auto& message : messages) {
            wal._onMESSAGE(leader, message);
        }
        {
            unique_lock lock(wal._replicateMutex);
            ASSERT_TRUE(wal._replicateCV.wait_for(lock, 5s, [&]() {
                return wal._replicateQueue.empty();
            }));
        }
        EXPECT_EQUAL(replica.getCommitCount(), base + 3);
        EXPECT_EQUAL(replica.getCommittedHash(), db.getCommittedHash());
        EXPECT_EQUAL(replica.read("SELECT COUNT(*) FROM broadcast;"), "3");

        // The stalled peer catches up through the next commit before the leader broadcasts it.
        source._onDisconnect(stalled);
        stalled->reset();
        stalledSocket = attach(stalled);
        ASSERT_EQUAL(write(db, "INSERT INTO broadcast VALUES (4);"), SQLITE_OK);
        source._onMESSAGE(stalled, source._addPeerHeaders(SData("SUBSCRIBE")));
        ASSERT_TRUE(stalled->subscribed);
        ASSERT_EQUAL(write(db, "INSERT INTO broadcast VALUES (5);"), SQLITE_OK);
        source._sendOutstandingTransactions();

        messages = takeMessages(*existingSocket);
        ASSERT_EQUAL(messages.size(), 2ul);
        EXPECT_EQUAL(messages[0].calcU64("ID"), base + 4);
        EXPECT_EQUAL(messages[1].calcU64("ID"), base + 5);
        messages = takeMessages(*stalledSocket);
        ASSERT_EQUAL(messages.size(), 2ul);
        EXPECT_EQUAL(messages[0].methodLine, "SUBSCRIPTION_APPROVED");
        EXPECT_EQUAL(messages[0].calcU64("NumCommits"), 0ull);
        EXPECT_EQUAL(messages[1].methodLine, "TRANSACTION");
        EXPECT_EQUAL(messages[1].calcU64("ID"), base + 5);
    }
} __SQLiteNodeBroadcastTest;

struct SQLiteNodeSyncReplayTest : tpunit::TestFixture
{
    SQLiteNodeSyncReplayTest() : tpunit::TestFixture("SQLiteNodeSyncReplay", TEST(SQLiteNodeSyncReplayTest::parallelCatchUp))
    {
    }

    static int pauseFirstInsert(unsigned, void* context, void* statement, void*)
    {
        if (SStartsWith(sqlite3_sql(static_cast<sqlite3_stmt*>(statement)), "INSERT INTO slow")) {
            static_cast<shared_future<void>*>(context)->wait_for(10s);
        }
        return 0;
    }

    void parallelCatchUp()
    {
        // Isolate the process-wide experimental journal setting from other fixtures.
        if (!getenv("BEDROCK_TEST_SYNC_REPLAY")) {
            ASSERT_EQUAL(system(("BEDROCK_TEST_SYNC_REPLAY=1 /proc/" + to_string(getpid()) +
                "/exe -only SQLiteNodeSyncReplay -useNewOutput false").c_str()), 0);
            return;
        }
        BedrockTester sourceFiles({}, {}, 0, 0, 0, false);
        uint64_t migrationID;
        {
            SQLitePool legacy(0, sourceFiles.getArg("-db"), 1000, 5000, 0, 0, true);
            SQLite& db = legacy.getBase();
            for (const string sql : {"CREATE TABLE migrated (v INTEGER);", "INSERT INTO migrated VALUES (7);"}) {
                ASSERT_TRUE(db.beginTransaction());
                ASSERT_TRUE(db.writeUnmodified(sql));
                ASSERT_TRUE(db.prepare());
                ASSERT_EQUAL(db.commit(), SQLITE_OK);
            }
            migrationID = db.getCommitCount();
        }
        SQLite::hctreeExperimentalMode = true;
        auto sourcePool = make_shared<SQLitePool>(0, sourceFiles.getArg("-db"), 1000, 5000, 0, 0, true);
        TestServer server;
        atomic<int> priority{1};
        atomic<uint64_t> maxFrames{0};
        const string peers = "localhost:15555?nodeName=peer";
        SQLiteNode source(server, sourcePool, "source", "", peers, priority, maxFrames, 1000000000, "1.0");
        source._changeState(SQLiteNodeState::LEADING);
        SQLite& db = sourcePool->getBase();
        for (const string sql : {"CREATE TABLE slow (v INTEGER); CREATE TABLE fast (v INTEGER);", "INSERT INTO slow VALUES (1);",
                                 "INSERT INTO fast VALUES (2);", "UPDATE slow SET v = v + 10;"}) {
            ASSERT_TRUE(db.beginTransaction());
            ASSERT_TRUE(db.writeUnmodified(sql));
            ASSERT_TRUE(db.prepare());
            ASSERT_EQUAL(db.commit(), SQLITE_OK);
        }
        const auto dependent = db.getCommitCount();
        const auto independent = dependent - 1;
        source._sendOutstandingTransactions();
        auto* peer = source.getPeerByName("peer");
        const uint64_t initialID = 1;
        peer->setCommit(initialID, "", 0);
        SData batch("SYNCHRONIZE_RESPONSE");
        source._queueSynchronize(&source, peer, db, batch, false);
        ASSERT_EQUAL(batch.calcU64("NumCommits"), dependent - initialID);
        SData entry;
        size_t offset = 0;
        string independentSnapshot;
        for (uint64_t cid = initialID + 1; cid <= dependent; ++cid) {
            const int size = entry.deserialize(batch.content.data() + offset, batch.content.size() - offset);
            ASSERT_GREATER_THAN(size, 0);
            offset += size;
            EXPECT_EQUAL(entry.calcU64("CommitIndex"), cid);
            if (cid <= migrationID) {
                EXPECT_EQUAL(entry.calcU64("Snapshot"), cid - 1);
            } else {
                EXPECT_TRUE(entry.calcU64("Snapshot") >= migrationID);
            }
            if (cid == independent) {
                EXPECT_TRUE(entry.calcU64("Snapshot") < cid - 1);
                independentSnapshot = entry["Snapshot"];
            }
        }

        for (auto state : {SQLiteNodeState::SYNCHRONIZING, SQLiteNodeState::SUBSCRIBING}) {
            batch.methodLine = state == SQLiteNodeState::SYNCHRONIZING ? "SYNCHRONIZE_RESPONSE" : "SUBSCRIPTION_APPROVED";
            for (bool parallel : {false, true}) {
                SQLite::parallelCommits = parallel;
                checkReplay(batch, state, parallel, dependent, db.getCommittedHash(), independentSnapshot);
                if (parallel) {
                    checkReplay(batch, state, parallel, dependent, db.getCommittedHash(), independentSnapshot, true);
                }
            }
        }
    }

    void checkReplay(const SData& batch, SQLiteNodeState state, bool parallel, uint64_t dependent, const string& expectedHash,
                     const string& independentSnapshot, bool interrupt = false)
    {
        BedrockTester followerFiles({}, {}, 0, 0, 0, false);
        auto followerPool = make_shared<SQLitePool>(0, followerFiles.getArg("-db"), 1000, 5000, 0, 0, true);
        TestServer server;
        atomic<int> priority{1};
        atomic<uint64_t> maxFrames{0};
        promise<void> release;
        auto resume = release.get_future().share();
        SQLiteNode follower(server, followerPool, "follower", "", "localhost:15555?nodeName=peer", priority, maxFrames, 1000000000, "1.0");
        follower._changeState(state);
        SQLite& replica = followerPool->getBase();
        const auto independent = dependent - 1;
        // Install the pause on every worker handle, independent of which worker picks up the INSERT.
        vector<size_t> handles;
        for (size_t i = 0; i < SQLiteNode::PARALLEL_REPLICATION_THREADS; ++i) {
            const auto index = followerPool->getIndex();
            handles.push_back(index);
            sqlite3_trace_v2(followerPool->initializeIndex(index).getDBHandle(), SQLITE_TRACE_STMT, pauseFirstInsert, &resume);
        }
        for (const auto index : handles) {
            followerPool->returnToPool(index);
        }
        auto* peer = follower.getPeerByName("peer");
        peer->loggedIn = true;
        peer->state = SQLiteNodeState::LEADING;
        if (state == SQLiteNodeState::SUBSCRIBING) {
            follower._leadPeer = peer;
        } else {
            follower._syncPeer = peer;
        }
        SData response = batch;
        response["CommitCount"] = to_string(dependent);
        response["Hash"] = expectedHash;
        follower._onMESSAGE(peer, response);

        // The peer can advance while the first INSERT is paused. A live entry can even be
        // independent of that INSERT, with the immediately preceding live ID still missing.
        SData progress("PING");
        progress["CommitCount"] = to_string(dependent + 2);
        progress["Hash"] = expectedHash;
        follower._onMESSAGE(peer, progress);
        EXPECT_EQUAL(peer->commitCount.load(), dependent + 2);
        SData live("TRANSACTION");
        live["ID"] = to_string(dependent + 2);
        live["Snapshot"] = to_string(independent - 2);
        live["NewHash"] = "";
        live["CommitCount"] = progress["CommitCount"];
        live["Hash"] = expectedHash;
        live["HashCommitID"] = to_string(dependent);
        if (state == SQLiteNodeState::SUBSCRIBING) {
            follower._onMESSAGE(peer, live);
        }
        {
            unique_lock lock(follower._replicateMutex);
            const bool batchPending = follower._replicateCV.wait_for(lock, 5s, [&]() {
                return follower._inFlightCommitIDs.contains(independent - 1) && follower._replicateQueue.contains(dependent);
            });
            EXPECT_TRUE(batchPending);
            if (parallel) {
                const bool finishedAhead = follower._replicateCV.wait_for(lock, 5s, [&]() {
                    return replica.getCommit(independent);
                });
                EXPECT_TRUE(finishedAhead);
            } else {
                EXPECT_TRUE(follower._nextReplication() == follower._replicateQueue.end());
                EXPECT_FALSE(follower._inFlightCommitIDs.contains(independent));
                EXPECT_FALSE(replica.getCommit(independent));
            }
            EXPECT_EQUAL(replica.getCommitCount(), independent - 2);
            EXPECT_FALSE(replica.getCommit(dependent));
            if (state == SQLiteNodeState::SUBSCRIBING) {
                EXPECT_TRUE(follower._replicateQueue.contains(dependent + 2));
                EXPECT_FALSE(follower._inFlightCommitIDs.contains(dependent + 2));
                EXPECT_FALSE(replica.getCommit(dependent + 2));
                EXPECT_TRUE(follower._nextReplication() == follower._replicateQueue.end());
            }
        }
        follower._stateTimeout = 0;
        EXPECT_FALSE(follower.update());
        EXPECT_TRUE(follower.getState() == state);
        if (interrupt) {
            // Hold the missing write open until teardown actually starts, with a later ID already in the journal.
            auto drain = async(launch::async, [&]() {
                unique_lock lock(follower._replicateMutex);
                const bool stopping = follower._replicateCV.wait_for(lock, 5s, [&]() {
                    return follower._replicateThreadShouldExitTime.load() != chrono::steady_clock::time_point{};
                });
                const auto duringDrain = follower.getState();
                release.set_value();
                return stopping && duringDrain == state;
            });
            if (state == SQLiteNodeState::SUBSCRIBING) {
                peer->reset();
                follower._onDisconnect(peer);
            } else {
                follower.beginShutdown();
                EXPECT_FALSE(follower.update());
            }
            EXPECT_TRUE(drain.get());
            EXPECT_TRUE(follower.getState() == SQLiteNodeState::SEARCHING);
            EXPECT_FALSE(follower._pendingSynchronization.has_value());
            EXPECT_TRUE(follower._replicateThreads.empty());
            EXPECT_TRUE(follower._replicateQueue.empty());
            EXPECT_EQUAL(replica.getCommitCount(), dependent);
            EXPECT_FALSE(replica.getCommit(dependent + 2));
            return;
        }
        release.set_value();
        ASSERT_TRUE(SQLiteNodeTester::finishBatch(follower));
        EXPECT_TRUE(follower.getState() == (state == SQLiteNodeState::SUBSCRIBING ? SQLiteNodeState::FOLLOWING : SQLiteNodeState::WAITING));
        EXPECT_EQUAL(replica.getCommitCount(), dependent);
        EXPECT_EQUAL(replica.getCommittedHash(), expectedHash);
        EXPECT_EQUAL(replica.read("SELECT snapshot FROM hct_journal WHERE cid = " + SQ(independent)), independentSnapshot);
        EXPECT_EQUAL(replica.read("SELECT v FROM migrated;"), "7");
        EXPECT_EQUAL(replica.read("SELECT v FROM slow;"), "11");
        EXPECT_EQUAL(replica.read("SELECT v FROM fast;"), "2");
        if (state == SQLiteNodeState::SUBSCRIBING) {
            {
                unique_lock lock(follower._replicateMutex);
                if (parallel) {
                    ASSERT_TRUE(follower._replicateCV.wait_for(lock, 5s, [&]() {
                        return replica.getCommit(dependent + 2);
                    }));
                } else {
                    EXPECT_FALSE(replica.getCommit(dependent + 2));
                }
                EXPECT_EQUAL(replica.getCommitCount(), dependent);
            }
            live["ID"] = to_string(dependent + 1);
            follower._onMESSAGE(peer, live);
            unique_lock lock(follower._replicateMutex);
            ASSERT_TRUE(follower._replicateCV.wait_for(lock, 5s, [&]() {
                return replica.getCommitCount() == dependent + 2;
            }));
            EXPECT_EQUAL(replica.getCommittedHash(), expectedHash);
        }
    }
} __SQLiteNodeSyncReplayTest;
