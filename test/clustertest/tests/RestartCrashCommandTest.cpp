#include <libstuff/JSON/Utils.h>
#include <libstuff/SData.h>
#include <test/clustertest/BedrockClusterTester.h>

struct RestartCrashCommandTest : tpunit::TestFixture
{
    RestartCrashCommandTest()
        : tpunit::TestFixture("RestartCrashCommand",
                              TEST(RestartCrashCommandTest::testBlacklistResyncAfterRestart),
                              TEST(RestartCrashCommandTest::testUpgradeDBCrashOnlyBlocksSameVersion))
    {
    }

    static void blacklistUpgradeDB(BedrockTester& node, const string& version)
    {
        SData upgrade("UpgradeDB");
        upgrade["version"] = version;
        SData crashCommand("CRASH_COMMAND");
        crashCommand.content = upgrade.serialize();
        node.executeWaitVerifyContent(crashCommand, "200 OK", true);
    }

    static SData insertQuery(int64_t id)
    {
        SData query("Query");
        query["Query"] = "INSERT INTO test VALUES(" + to_string(id) + ", 'value');";
        return query;
    }

    void testUpgradeDBCrashOnlyBlocksSameVersion()
    {
        BedrockClusterTester tester(ClusterSize::THREE_NODE_CLUSTER);
        BedrockTester& leader = tester.getTester(0);
        BedrockTester& follower = tester.getTester(1);
        ASSERT_TRUE(follower.waitForState("FOLLOWING"));
        STable status = JSON::Utils::toSTable(JSON::Value::parse(follower.executeWaitVerifyContent(SData("Status"), "200 OK", true)));
        const string version = status["version"];
        ASSERT_FALSE(version.empty());

        // Two other builds crashed in UpgradeDB. More than one entry would block any other command entirely.
        for (size_t i : {0, 1, 2}) {
            blacklistUpgradeDB(tester.getTester(i), "otherBuildA");
            blacklistUpgradeDB(tester.getTester(i), "otherBuildB");
        }

        // Node 1 can lead briefly while the cluster starts, and a process that already upgraded never upgrades again.
        // Restart it so it has to run its own UpgradeDB when it takes over, and it only serves writes if that runs.
        tester.stopNode(1);
        tester.startNode(1);
        ASSERT_TRUE(follower.waitForState("FOLLOWING"));
        tester.stopNode(0);
        ASSERT_TRUE(follower.waitForState("LEADING"));
        SData write = insertQuery(1);
        write["timeout"] = "30000";
        follower.executeWaitVerifyContent(write, "200");

        // Now this build's UpgradeDB crashed too. The restarted node gets the blacklist from its peers on login, then
        // takes leadership back because it has the highest priority, and must not run the crashing upgrade.
        blacklistUpgradeDB(tester.getTester(1), version);
        blacklistUpgradeDB(tester.getTester(2), version);
        tester.startNode(0);
        ASSERT_TRUE(leader.waitForState("LEADING"));
        write = insertQuery(2);
        write["timeout"] = "5000";
        leader.executeWaitVerifyContent(write, "555");

        // Clearing the blacklist lets the leader upgrade and serve writes again.
        for (size_t i : {0, 1, 2}) {
            tester.getTester(i).executeWaitVerifyContent(SData("ClearCrashCommands"), "200 OK", true);
        }
        leader.executeWaitVerifyContent(insertQuery(3), "200", false, 10'000'000);
    }

    void testBlacklistResyncAfterRestart()
    {
        BedrockClusterTester tester(ClusterSize::THREE_NODE_CLUSTER);
        BedrockTester& follower = tester.getTester(1);
        ASSERT_TRUE(follower.waitForState("FOLLOWING"));

        SData blacklistedRequest("OpenApp");
        blacklistedRequest["accountID"] = "12957057";
        SData crashCommand("CRASH_COMMAND");
        crashCommand.content = blacklistedRequest.serialize();

        STable restriction;
        restriction["accountID"] = "12957057";
        STable entry;
        entry["OpenApp"] = SComposeJSONArray(vector<string>{SComposeJSONObject(restriction)});
        const string expectedBlacklist = SComposeJSONArray(vector<string>{SComposeJSONObject(entry)});

        for (size_t i : {0, 1, 2}) {
            BedrockTester& node = tester.getTester(i);
            node.executeWaitVerifyContent(crashCommand, "200 OK", true);
            STable status = JSON::Utils::toSTable(JSON::Value::parse(node.executeWaitVerifyContent(SData("Status"), "200 OK", true)));
            ASSERT_EQUAL(status["crashCommands"], "1");
            ASSERT_EQUAL(status["crashCommandList"], expectedBlacklist);
        }

        // Unlike detach/attach, a process restart loses the local in-memory blacklist.
        tester.stopNode(1);
        tester.startNode(1);
        ASSERT_TRUE(follower.waitForState("FOLLOWING"));

        // Allow asynchronous login-time replay to finish before checking recovery.
        follower.waitForStatusTerm("crashCommands", "1", 10'000'000);
        STable status = JSON::Utils::toSTable(JSON::Value::parse(follower.executeWaitVerifyContent(SData("Status"), "200 OK", true)));
        ASSERT_EQUAL(status["crashCommands"], "1");
        ASSERT_EQUAL(status["crashCommandList"], expectedBlacklist);
    }
} __RestartCrashCommandTest;
