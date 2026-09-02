#include <plugins/PrometheusMetricPlugin.h>
#include <test/lib/BedrockTester.h>
#include <unistd.h>

namespace {
string scrapePrometheus(uint16_t port) {
    int socket = S_socket("127.0.0.1:" + to_string(port), true, false, true);
    SASSERT(socket > 0);
    SFastBuffer request("GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    SASSERT(S_sendconsume(socket, request));

    SFastBuffer response;
    while (S_recvappend(socket, response)) {}
    close(socket);
    return string(response.c_str(), response.size());
}
}

struct PrometheusMetricPluginTest : tpunit::TestFixture {
    PrometheusMetricPluginTest()
      : tpunit::TestFixture("PrometheusMetricPlugin",
                            TEST(PrometheusMetricPluginTest::aggregatesCountersAndGauges),
                            TEST(PrometheusMetricPluginTest::rendersTimingHistograms),
                            TEST(PrometheusMetricPluginTest::escapesLabels),
                            TEST(PrometheusMetricPluginTest::exportsBedrockMetrics)) {}

    void aggregatesCountersAndGauges() {
        PrometheusMetricRegistry registry;
        registry.record(Metric{.name = "bedrock.requests", .type = MetricType::Counter, .value = 2});
        registry.record(Metric{.name = "bedrock.requests", .type = MetricType::Counter, .value = 3});
        registry.record(Metric{.name = "bedrock.queue.depth", .type = MetricType::Gauge, .value = 4});
        registry.record(Metric{.name = "bedrock.queue.depth", .type = MetricType::Gauge, .value = 0});
        string output = registry.render();
        ASSERT_TRUE(SContains(output, "# TYPE bedrock_requests_total counter\n"));
        ASSERT_TRUE(SContains(output, "bedrock_requests_total 5\n"));
        ASSERT_TRUE(SContains(output, "bedrock_queue_depth 0\n"));
    }

    void rendersTimingHistograms() {
        PrometheusMetricRegistry registry;
        registry.record(Metric{.name = "bedrock.requestTime", .type = MetricType::Timing, .value = 5});
        registry.record(Metric{.name = "bedrock.requestTime", .type = MetricType::Timing, .value = 20});
        string output = registry.render();
        ASSERT_TRUE(SContains(output, "# TYPE bedrock_requestTime histogram\n"));
        ASSERT_TRUE(SContains(output, "bedrock_requestTime_bucket{le=\"5\"} 1\n"));
        ASSERT_TRUE(SContains(output, "bedrock_requestTime_bucket{le=\"25\"} 2\n"));
        ASSERT_TRUE(SContains(output, "bedrock_requestTime_sum 25\n"));
        ASSERT_TRUE(SContains(output, "bedrock_requestTime_count 2\n"));
    }

    void escapesLabels() {
        PrometheusMetricRegistry registry;
        registry.record(Metric{
            .name = "bedrock.tagged",
            .type = MetricType::Gauge,
            .value = 1,
            .tags = {{"command.name", "Query\n\"all\""}},
        });
        string output = registry.render();
        ASSERT_TRUE(SContains(output, "command_name=\"Query\\n\\\"all\\\"\""));
    }

    void exportsBedrockMetrics() {
        // A real command must flow through Bedrock's router before the scrape,
        // proving the configured listener exports server-generated metrics.
        uint16_t prometheusPort = BedrockTester::ports.getPort();
        {
            BedrockTester tester({{"-metricPlugins", "PROMETHEUS"},
                                  {"-prometheusServer", "127.0.0.1:" + to_string(prometheusPort)}}, {});
            SData query("Query");
            query["query"] = "CREATE TABLE sync_metric_test (id INTEGER);";
            query["writeConsistency"] = "2"; // QUORUM
            tester.executeWaitVerifyContent(query);
            string response = scrapePrometheus(prometheusPort);
            ASSERT_TRUE(SStartsWith(response, "HTTP/1.1 200 OK\r\n"));
            ASSERT_TRUE(SContains(response, "Content-Type: text/plain; version=0.0.4; charset=utf-8"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThreadQueue_enqueue_total 1\n"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThreadQueue_depth "));
            ASSERT_TRUE(SContains(response, "bedrock_syncThread_dequeue_total 1\n"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThread_depth 0\n"));
        }
        BedrockTester::ports.returnPort(prometheusPort);
    }
} __PrometheusMetricPluginTest;
