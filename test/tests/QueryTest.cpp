#include <libstuff/JSON/Value.h>
#include "libstuff/libstuff.h"
#include <libstuff/SData.h>
#include <plugins/MySQL.h>
#include <test/lib/BedrockTester.h>

struct QueryTest : tpunit::TestFixture
{
    QueryTest()
        : tpunit::TestFixture("Query",
                              BEFORE_CLASS(QueryTest::setup),
                              TEST(QueryTest::testMissing),
                              TEST(QueryTest::testNoSemicolon),
                              TEST(QueryTest::testBad),
                              TEST(QueryTest::testOK),
                              TEST(QueryTest::testInvalidMySQLResult),
                              TEST(QueryTest::testWrite),
                              TEST(QueryTest::testReturnLastInsertRowID),
                              TEST(QueryTest::testWriteInSecondStatement),
                              TEST(QueryTest::testNoWhere),
                              TEST(QueryTest::testPercentile),
                              AFTER_CLASS(QueryTest::tearDown))
    {
    }

    BedrockTester* tester;
    uint16_t mysqlPort = 0;

    void setup()
    {
        tester = new BedrockTester({}, {
            "CREATE TABLE queryTest (key INTEGER, value TEXT);",
        });
    }

    void tearDown()
    {
        delete tester;
        if (mysqlPort) {
            BedrockTester::ports.returnPort(mysqlPort);
        }
    }

    void testMissing()
    {
        SData query("Query");
        query["ReadDBFlags"] = "-json";
        query["query"] = "";
        tester->executeWaitVerifyContent(query, "402 Missing query");
    }

    void testNoSemicolon()
    {
        SData query("Query");
        query["query"] = "SELECT MAX(key) FROM queryTest";
        tester->executeWaitVerifyContent(query, "502 Query Missing Semicolon");
    }

    void testBad()
    {
        SData query("Query");
        query["query"] = "this is a garbage query;";
        tester->executeWaitVerifyContent(query, "402 Bad query");
    }

    void testOK()
    {
        SData query("Query");
        query["query"] = "SELECT 1;";
        tester->executeWaitVerifyContent(query, "200 OK");
    }

    void testInvalidMySQLResult()
    {
        mysqlPort = BedrockTester::ports.getPort();
        BedrockTester mysqlTester({{"-plugins", "db,mysql"}, {"-mysql.host", "127.0.0.1:" + to_string(mysqlPort)}}, {});
        STCPManager::Socket socket(mysqlTester.getArg("-mysql.host"), false);
        MySQLPacket response;
        auto receivePacket = [&] {
            const uint64_t deadline = STimeNow() + 5'000'000;
            while (STimeNow() < deadline) {
                const int bytes = response.deserialize(socket.recvBuffer.c_str(), socket.recvBuffer.size());
                if (bytes) {
                    socket.recvBuffer.consumeFront(bytes);
                    return true;
                }
                if (socket.state == STCPManager::Socket::CLOSED) {
                    return false;
                }
                fd_map fdm;
                STCPManager::prePoll(fdm, socket);
                S_poll(fdm, 100'000);
                STCPManager::postPoll(fdm, socket);
            }
            return false;
        };

        ASSERT_TRUE(receivePacket());

        // SQLite emits Inf for this valid query, which cannot be parsed as JSON.
        MySQLPacket query;
        query.sequenceID = 0;
        query.payload = "\x03SELECT 1e999 AS value;";
        ASSERT_TRUE(socket.send(query.serialize()));
        ASSERT_TRUE(receivePacket());
        ASSERT_EQUAL(response.serialize(), MySQLPacket::serializeERR(0, 500, "Failed to deserialize query result"));

        // The connection and server remain usable after the failed result conversion.
        query.payload = "\x03SELECT 1 AS value;";
        ASSERT_TRUE(socket.send(query.serialize()));
        ASSERT_TRUE(receivePacket());
        ASSERT_EQUAL(response.payload, MySQLPacket::lenEncInt(1));
    }

    void testWrite()
    {
        SData query("Query");
        query["ReadDBFlags"] = "-json";
        query["query"] = "INSERT INTO queryTest VALUES(1, 'first value');";
        tester->executeWaitVerifyContent(query);

        query["query"] = "SELECT value FROM queryTest WHERE key = 1;";
        string resultJSON = tester->executeWaitMultipleData({query})[0].content;

        // Parse the first item in the first row of results and check that.
        ASSERT_EQUAL(JSON::Value::parse(resultJSON)[0]["value"].getString(), "first value");
    }

    void testReturnLastInsertRowID()
    {
        SData query("Query");
        query["ReadDBFlags"] = "-json";

        // A plain insert returns the row ID by default.
        query["query"] = "INSERT INTO queryTest (rowid, key, value) VALUES (101, 101, 'plain');";
        const SData defaultResponse = tester->executeWaitMultipleData({query}).front();
        ASSERT_EQUAL(defaultResponse.methodLine, "200 OK");
        ASSERT_EQUAL(defaultResponse["lastInsertRowID"], "101");

        // With row IDs disabled, both the initial insert and the ignored duplicate succeed without a row ID.
        query["ReturnLastInsertRowID"] = "false";
        query["query"] = "INSERT OR IGNORE INTO queryTest (rowid, key, value) VALUES (102, 102, 'first');";
        const SData inserted = tester->executeWaitMultipleData({query}).front();
        ASSERT_EQUAL(inserted.methodLine, "200 OK");
        ASSERT_FALSE(inserted.isSet("lastInsertRowID"));

        query["query"] = "INSERT OR IGNORE INTO queryTest (rowid, key, value) VALUES (102, 102, 'later');";
        const SData ignored = tester->executeWaitMultipleData({query}).front();
        ASSERT_EQUAL(ignored.methodLine, "200 OK");
        ASSERT_FALSE(ignored.isSet("lastInsertRowID"));

        query["query"] = "SELECT value FROM queryTest WHERE rowid = 102;";
        const string resultJSON = tester->executeWaitVerifyContent(query);
        ASSERT_EQUAL(JSON::Value::parse(resultJSON)[0]["value"].getString(), "first");
    }

    void testWriteInSecondStatement()
    {
        SData query("Query");
        query["ReadDBFlags"] = "-json";
        query["query"] = "SELECT 1; INSERT INTO queryTest VALUES(2, 'second value');";
        tester->executeWaitVerifyContent(query);

        query["query"] = "SELECT value FROM queryTest WHERE key = 2;";
        string resultJSON = tester->executeWaitMultipleData({query})[0].content;

        // Parse the first item in the first row of results and check that.
        ASSERT_EQUAL(JSON::Value::parse(resultJSON)[0]["value"].getString(), "second value");
    }

    void testNoWhere()
    {
        SData query("Query");
        query["query"] = "DELETE FROM queryTest;";
        tester->executeWaitVerifyContent(query, "502 Query aborted");
    }

    // Verify the SQLITE_ENABLE_PERCENTILE functions (median, percentile,
    // percentile_cont, percentile_disc) are compiled in and registered.
    void testPercentile()
    {
        // The values 10, 20, 30, 40, 50 are supplied inline so this test doesn't depend
        // on any rows left behind in queryTest by earlier tests.
        const string values = "(SELECT 10 AS v UNION ALL SELECT 20 UNION ALL SELECT 30 UNION ALL SELECT 40 UNION ALL SELECT 50)";

        auto scalarResult = [&](const string& expression) -> double {
            SData query("Query");
            query["ReadDBFlags"] = "-json";
            query["query"] = "SELECT " + expression + " AS result FROM " + values + ";";
            string resultJSON = tester->executeWaitMultipleData({query})[0].content;
            return JSON::Value::parse(resultJSON)[0]["result"].getFloat();
        };

        // median(v) == percentile(v, 50) == the middle value.
        ASSERT_EQUAL(scalarResult("median(v)"), 30.0);

        // percentile(v, P) interpolates at P*(N-1)/100; with N=5, P=25 lands exactly on the second value.
        ASSERT_EQUAL(scalarResult("percentile(v, 25)"), 20.0);
        ASSERT_EQUAL(scalarResult("percentile(v, 0)"), 10.0);
        ASSERT_EQUAL(scalarResult("percentile(v, 100)"), 50.0);

        // percentile_cont(v, F) is percentile(v, F*100).
        ASSERT_EQUAL(scalarResult("percentile_cont(v, 0.25)"), 20.0);

        // percentile_disc(v, F) returns one of the input values rather than interpolating.
        ASSERT_EQUAL(scalarResult("percentile_disc(v, 0.5)"), 30.0);
    }
} __QueryTest;
