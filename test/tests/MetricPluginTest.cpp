#include <BedrockMetricPlugin.h>
#include <BedrockMetrics.h>
#include <test/lib/BedrockTester.h>

namespace {
class QueueMetricPlugin : public BedrockMetricPlugin {
  public:
    QueueMetricPlugin(const SData& args, size_t maxQueueSize)
      : BedrockMetricPlugin(args, maxQueueSize) {}

    const string& getName() const override { return name; }
    vector<Metric> drain(size_t count) { return drainUpTo(count); }
    bool wait(Metric& metric, uint64_t timeoutMs) { return waitDequeue(metric, timeoutMs); }

  private:
    const string name{"QueueTest"};
};

class RecordingMetricPlugin : public BedrockMetricPlugin {
  public:
    explicit RecordingMetricPlugin(const SData& args) : BedrockMetricPlugin(args) {}

    const string& getName() const override { return name; }
    void record(Metric metric) override { metrics.emplace_back(std::move(metric)); }

    vector<Metric> metrics;

  private:
    const string name{"RecordingTest"};
};
}

struct MetricPluginTest : tpunit::TestFixture {
    MetricPluginTest()
      : tpunit::TestFixture("MetricPlugin",
                            TEST(MetricPluginTest::boundedQueue),
                            TEST(MetricPluginTest::stopWakesWaiter),
                            TEST(MetricPluginTest::globalRouterLifetime),
                            TEST(MetricPluginTest::dualExporterDelivery)) {}

    void boundedQueue() {
        SData args;
        QueueMetricPlugin plugin(args, 1);
        ASSERT_TRUE(plugin.enqueue(Metric{.name = "first"}));
        ASSERT_FALSE(plugin.enqueue(Metric{.name = "second"}));
        ASSERT_EQUAL((uint64_t)1, plugin.droppedCount());
        vector<Metric> metrics = plugin.drain(2);
        ASSERT_EQUAL((size_t)1, metrics.size());
        ASSERT_EQUAL("first", metrics[0].name);
    }

    void stopWakesWaiter() {
        SData args;
        QueueMetricPlugin plugin(args, 1);
        atomic<bool> finished{false};
        atomic<bool> dequeued{true};
        thread waiter([&]() {
            Metric metric;
            dequeued = plugin.wait(metric, 10'000);
            finished = true;
        });
        plugin.stop();
        waiter.join();
        ASSERT_TRUE(finished);
        ASSERT_FALSE(dequeued);
        ASSERT_FALSE(plugin.enqueue(Metric{.name = "afterStop"}));
    }

    void globalRouterLifetime() {
        SData args;
        auto firstPlugin = make_shared<RecordingMetricPlugin>(args);
        auto firstRouter = make_shared<BedrockMetricRouter>();
        firstRouter->addPlugin(firstPlugin);
        uint64_t firstToken = SetGlobalMetricRouter(firstRouter);

        auto secondPlugin = make_shared<RecordingMetricPlugin>(args);
        auto secondRouter = make_shared<BedrockMetricRouter>();
        secondRouter->addPlugin(secondPlugin);
        uint64_t secondToken = SetGlobalMetricRouter(secondRouter);

        ClearGlobalMetricRouter(firstToken);
        GlobalRecordMetric(Metric{.name = "current"});
        ASSERT_TRUE(firstPlugin->metrics.empty());
        ASSERT_EQUAL((size_t)1, secondPlugin->metrics.size());

        ClearGlobalMetricRouter(secondToken);
        GlobalRecordMetric(Metric{.name = "cleared"});
        ASSERT_EQUAL((size_t)1, secondPlugin->metrics.size());
        ASSERT_TRUE(firstPlugin->metrics.empty());
    }

    void dualExporterDelivery() {
        SData args;
        auto first = make_shared<RecordingMetricPlugin>(args);
        auto second = make_shared<RecordingMetricPlugin>(args);
        BedrockMetricRouter router;
        router.addPlugin(first);
        router.addPlugin(second);
        router.record(Metric{.name = "bedrock.test", .type = MetricType::Counter, .value = 2});
        ASSERT_EQUAL((size_t)1, first->metrics.size());
        ASSERT_EQUAL((size_t)1, second->metrics.size());
        ASSERT_EQUAL((uint64_t)2, second->metrics[0].value);
    }
} __MetricPluginTest;
