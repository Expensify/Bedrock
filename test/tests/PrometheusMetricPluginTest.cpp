#include <BedrockMetrics.h>
#include <plugins/PrometheusMetricPlugin.h>
#include <test/lib/BedrockTester.h>

namespace {
class TestSocket : public STCPManager::Socket {
  public:
    TestSocket() : STCPManager::Socket(-1, STCPManager::Socket::CONNECTED) {}

    bool send(const string& buffer, size_t* bytesSentCount = nullptr) override {
        response += buffer;
        if (bytesSentCount) {
            *bytesSentCount = buffer.size();
        }
        return true;
    }

    string response;
};
}

struct PrometheusMetricPluginTest : tpunit::TestFixture {
    PrometheusMetricPluginTest()
      : tpunit::TestFixture("PrometheusMetricPlugin",
                            TEST(PrometheusMetricPluginTest::aggregatesCountersAndGauges),
                            TEST(PrometheusMetricPluginTest::rendersTimingHistograms),
                            TEST(PrometheusMetricPluginTest::escapesLabels),
                            TEST(PrometheusMetricPluginTest::servesMetricsEndpoint)) {}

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
        ASSERT_TRUE(SContains(output, "command_name_"));
        ASSERT_TRUE(SContains(output, "=\"Query\\n\\\"all\\\"\""));
    }

    void servesMetricsEndpoint() {
        SData args;
        args["-prometheusServer"] = "127.0.0.1:9100";
        PrometheusMetricPlugin plugin(args);
        plugin.record(Metric{.name = "bedrock.requests", .type = MetricType::Counter, .value = 1});
        TestSocket socket;
        socket.recvBuffer += "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
        SData ignoredRequest;
        plugin.onPortRecv(&socket, ignoredRequest);
        ASSERT_TRUE(SStartsWith(socket.response, "HTTP/1.1 200 OK\r\n"));
        ASSERT_TRUE(SContains(socket.response, "Content-Type: text/plain; version=0.0.4; charset=utf-8"));
        ASSERT_TRUE(SContains(socket.response, "bedrock_requests_total 1\n"));
        ASSERT_TRUE(ignoredRequest.empty());
    }
} __PrometheusMetricPluginTest;
