#include <arpa/inet.h>
#include <plugins/StatsDMetricPlugin.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <test/lib/BedrockTester.h>
#include <unistd.h>

struct StatsDMetricPluginTest : tpunit::TestFixture {
    StatsDMetricPluginTest()
      : tpunit::TestFixture("StatsDMetricPlugin",
                            TEST(StatsDMetricPluginTest::formatsTypes),
                            TEST(StatsDMetricPluginTest::formatsTagsAndSampling),
                            TEST(StatsDMetricPluginTest::exportsBedrockMetrics)) {}

    void formatsTypes() {
        ASSERT_TRUE(SEndsWith(StatsDMetricPlugin::formatLine(Metric{
            .name = "bedrock.requests", .type = MetricType::Counter, .value = 2}),
            ".bedrock.requests:2|c"));
        ASSERT_TRUE(SEndsWith(StatsDMetricPlugin::formatLine(Metric{
            .name = "bedrock.depth", .type = MetricType::Gauge, .value = 0}),
            ".bedrock.depth:0|g"));
        ASSERT_TRUE(SEndsWith(StatsDMetricPlugin::formatLine(Metric{
            .name = "bedrock.time", .type = MetricType::Timing, .value = 25}),
            ".bedrock.time:25|ms"));
    }

    void formatsTagsAndSampling() {
        string line = StatsDMetricPlugin::formatLine(Metric{
            .name = "bedrock.metric name",
            .type = MetricType::Counter,
            .value = 1,
            .tags = {{"command name", "Query:value"}},
            .sampleRate = 0.5,
        });
        ASSERT_TRUE(SContains(line, ".bedrock.metric_name:1|c|@0.5"));
        ASSERT_TRUE(SContains(line, "|#command_name:Query_value"));
    }

    void exportsBedrockMetrics() {
        // Bind a local UDP collector before starting Bedrock so a real command
        // can prove the StatsD worker sends server-generated observations.
        uint16_t statsdPort = BedrockTester::ports.getPort();
        int collector = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(statsdPort);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        SASSERT(bind(collector, (sockaddr*)&address, sizeof(address)) == 0);
        timeval timeout{.tv_sec = 1, .tv_usec = 0};
        setsockopt(collector, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));

        bool foundEnqueue = false;
        bool foundEnqueueDepth = false;
        bool foundDequeue = false;
        bool foundDequeueDepth = false;
        {
            BedrockTester tester({{"-metricPlugins", "STATSD"},
                                  {"-statsdServer", "127.0.0.1:" + to_string(statsdPort)}}, {});
            SData query("Query");
            query["query"] = "CREATE TABLE sync_metric_test (id INTEGER);";
            query["writeConsistency"] = "2"; // QUORUM
            tester.executeWaitVerifyContent(query);
            uint64_t deadline = STimeNow() + 5'000'000;
            while ((!foundEnqueue || !foundEnqueueDepth || !foundDequeue || !foundDequeueDepth) &&
                   STimeNow() < deadline) {
                char buffer[65'536];
                ssize_t bytes = recv(collector, buffer, sizeof(buffer), 0);
                if (bytes > 0) {
                    string metrics(buffer, bytes);
                    foundEnqueue = foundEnqueue || SContains(metrics, ".bedrock.syncThreadQueue.enqueue:1|c");
                    foundEnqueueDepth = foundEnqueueDepth ||
                                        SContains(metrics, ".bedrock.syncThreadQueue.depth:0|g") ||
                                        SContains(metrics, ".bedrock.syncThreadQueue.depth:1|g");
                    foundDequeue = foundDequeue || SContains(metrics, ".bedrock.syncThread.dequeue:1|c");
                    foundDequeueDepth = foundDequeueDepth || SContains(metrics, ".bedrock.syncThread.depth:0|g");
                }
            }
        }
        close(collector);
        BedrockTester::ports.returnPort(statsdPort);
        ASSERT_TRUE(foundEnqueue);
        ASSERT_TRUE(foundEnqueueDepth);
        ASSERT_TRUE(foundDequeue);
        ASSERT_TRUE(foundDequeueDepth);
    }
} __StatsDMetricPluginTest;
