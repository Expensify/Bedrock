#include <plugins/PrometheusMetricPlugin.h>
#include <cerrno>
#include <poll.h>
#include <sys/socket.h>
#include <test/lib/BedrockTester.h>
#include <unistd.h>

namespace {
size_t countOccurrences(const string& value, const string& match) {
    size_t count = 0;
    size_t offset = 0;
    while ((offset = value.find(match, offset)) != string::npos) {
        count++;
        offset += match.size();
    }
    return count;
}

string scrapePrometheus(uint16_t port) {
    int socket = S_socket("127.0.0.1:" + to_string(port), true, false, true);
    if (socket <= 0) {
        return "";
    }
    SFastBuffer request("GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    if (!S_sendconsume(socket, request)) {
        close(socket);
        return "";
    }

    string response;
    uint64_t deadline = STimeNow() + 10'000'000;
    while (STimeNow() < deadline) {
        pollfd descriptor{socket, POLLIN | POLLHUP, 0};
        int result = poll(&descriptor, 1, 100);
        if (result < 0 && errno == EINTR) {
            continue;
        }
        if (result < 0) {
            break;
        }
        if (result > 0) {
            char buffer[4096];
            ssize_t bytes = recv(socket, buffer, sizeof(buffer), 0);
            if (bytes <= 0) {
                break;
            }
            response.append(buffer, bytes);
        }
    }
    close(socket);
    return response;
}

void waitForSocketsClosed(int idleSocket, int partialSocket, uint64_t deadline,
                          bool& idleClosed, bool& partialClosed) {
    while (!idleClosed || !partialClosed) {
        uint64_t now = STimeNow();
        if (now >= deadline) {
            return;
        }
        uint64_t remainingUS = deadline - now;
        pollfd descriptors[] = {
            {idleClosed ? -1 : idleSocket, POLLIN | POLLHUP, 0},
            {partialClosed ? -1 : partialSocket, POLLIN | POLLHUP, 0},
        };
        int result = poll(descriptors, 2, (int)min<uint64_t>(remainingUS / 1000 + 1, 100));
        if (result < 0 && errno == EINTR) {
            continue;
        }
        if (result <= 0) {
            continue;
        }
        for (size_t i = 0; i < 2; i++) {
            if (!descriptors[i].revents) {
                continue;
            }
            char byte;
            ssize_t bytes = recv(descriptors[i].fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
            if (bytes == 0 || (bytes < 0 && (errno == ECONNRESET || errno == ENOTCONN))) {
                if (i) {
                    partialClosed = true;
                } else {
                    idleClosed = true;
                }
            }
        }
    }
}

bool socketIsClosed(int socket) {
    pollfd descriptor{socket, POLLIN | POLLHUP, 0};
    if (poll(&descriptor, 1, 0) <= 0) {
        return false;
    }
    char byte;
    ssize_t bytes = recv(socket, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
    return bytes == 0 || (bytes < 0 && (errno == ECONNRESET || errno == ENOTCONN));
}
}

struct PrometheusMetricPluginTest : tpunit::TestFixture {
    PrometheusMetricPluginTest()
      : tpunit::TestFixture("PrometheusMetricPlugin",
                            TEST(PrometheusMetricPluginTest::aggregatesCountersAndGauges),
                            TEST(PrometheusMetricPluginTest::rendersTimingHistograms),
                            TEST(PrometheusMetricPluginTest::escapesLabels),
                            TEST(PrometheusMetricPluginTest::exportsBedrockMetrics),
                            TEST(PrometheusMetricPluginTest::boundsRequestLifetime)) {}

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
        registry.record(Metric{
            .name = "bedrock.request.duration",
            .type = MetricType::Timing,
            .value = 0.5,
            .tags = {{"command", "Ping"}},
        });
        registry.record(Metric{
            .name = "bedrock.request.duration",
            .type = MetricType::Timing,
            .value = 2,
            .tags = {{"command", "Query"}},
        });
        registry.record(Metric{
            .name = "bedrock.request.phase.duration",
            .type = MetricType::Timing,
            .value = 1,
            .tags = {{"command", "Query"}, {"phase", "peek"}},
        });
        string output = registry.render();
        ASSERT_EQUAL((size_t)1, countOccurrences(output, "# TYPE bedrock_request_duration_seconds histogram\n"));
        ASSERT_EQUAL((size_t)1, countOccurrences(output, "# TYPE bedrock_request_phase_duration_seconds histogram\n"));
        ASSERT_TRUE(SContains(output, "bedrock_request_duration_seconds_bucket{command=\"Ping\",le=\"0.001\"} 1\n"));
        ASSERT_TRUE(SContains(output, "bedrock_request_duration_seconds_sum{command=\"Ping\"} 0.0005\n"));
        ASSERT_TRUE(SContains(output, "bedrock_request_duration_seconds_count{command=\"Ping\"} 1\n"));
        ASSERT_TRUE(SContains(output, "bedrock_request_duration_seconds_count{command=\"Query\"} 1\n"));
        ASSERT_TRUE(SContains(output, "bedrock_request_phase_duration_seconds_bucket{command=\"Query\",phase=\"peek\",le=\"0.001\"} 1\n"));
        ASSERT_FALSE(SContains(output, "bedrock_request_duration_Ping"));
        ASSERT_FALSE(SContains(output, "bedrock_request_duration_Query"));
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
            SData query("Query /private-metric-path HTTP/1.1");
            query["query"] = "CREATE TABLE sync_metric_test (id INTEGER);";
            query["writeConsistency"] = "2"; // QUORUM
            query["privateHeader"] = "private-header-value";
            query.content = "private-body-value";
            tester.executeWaitVerifyContent(query);
            string response = scrapePrometheus(prometheusPort);
            ASSERT_TRUE(SStartsWith(response, "HTTP/1.1 200 OK\r\n"));
            ASSERT_TRUE(SContains(response, "Content-Type: text/plain; version=0.0.4; charset=utf-8"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThreadQueue_enqueue_total 1\n"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThreadQueue_depth "));
            ASSERT_TRUE(SContains(response, "bedrock_syncThread_dequeue_total 1\n"));
            ASSERT_TRUE(SContains(response, "bedrock_syncThread_depth 0\n"));
            ASSERT_TRUE(SContains(response, "bedrock_request_duration_seconds_count{command=\"Query\"}"));
            ASSERT_TRUE(SContains(response, "bedrock_request_phase_duration_seconds_count{command=\"Query\",phase=\"process\"}"));
            ASSERT_TRUE(SContains(response, "bedrock_request_phase_executions_total{command=\"Query\",phase=\"process\"}"));
            ASSERT_FALSE(SContains(response, "private-metric-path"));
            ASSERT_FALSE(SContains(response, "private_metric_path"));
            ASSERT_FALSE(SContains(response, "private-header-value"));
            ASSERT_FALSE(SContains(response, "private-body-value"));
            ASSERT_FALSE(SContains(response, "bedrock_requestTime"));
            ASSERT_FALSE(SContains(response, "bedrock_request_duration_Query"));
        }
        BedrockTester::ports.returnPort(prometheusPort);
    }

    void boundsRequestLifetime() {
        uint16_t prometheusPort = BedrockTester::ports.getPort();
        bool idleClosed = false;
        bool idleStayedOpen = false;
        bool partialClosed = false;
        bool partialStayedOpen = false;
        bool scrapeSucceeded = false;
        {
            BedrockTester tester({{"-metricPlugins", "PROMETHEUS"},
                                  {"-prometheusServer", "127.0.0.1:" + to_string(prometheusPort)}}, {});
            int idleSocket = S_socket("127.0.0.1:" + to_string(prometheusPort), true, false, true);
            int partialSocket = S_socket("127.0.0.1:" + to_string(prometheusPort), true, false, true);
            uint64_t connectedAt = STimeNow();
            SFastBuffer partialRequest("GET /met");
            SASSERT(S_sendconsume(partialSocket, partialRequest));

            usleep(3'000'000);
            idleStayedOpen = !socketIsClosed(idleSocket);
            partialStayedOpen = !socketIsClosed(partialSocket);
            SFastBuffer remainingRequest("rics HTTP/1.1\r\n");
            partialStayedOpen = partialStayedOpen && S_sendconsume(partialSocket, remainingRequest);
            uint64_t deadline = connectedAt + 7'000'000;
            waitForSocketsClosed(idleSocket, partialSocket, deadline, idleClosed, partialClosed);
            close(idleSocket);
            close(partialSocket);

            string response = scrapePrometheus(prometheusPort);
            scrapeSucceeded = SStartsWith(response, "HTTP/1.1 200 OK\r\n");
        }
        BedrockTester::ports.returnPort(prometheusPort);
        ASSERT_TRUE(idleStayedOpen);
        ASSERT_TRUE(partialStayedOpen);
        ASSERT_TRUE(idleClosed);
        ASSERT_TRUE(partialClosed);
        ASSERT_TRUE(scrapeSucceeded);
    }
} __PrometheusMetricPluginTest;
