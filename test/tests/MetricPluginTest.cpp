#include <BedrockMetricPlugin.h>
#include <BedrockMetrics.h>
#include <test/lib/BedrockTester.h>

namespace {
class QueueMetricPlugin : public BedrockMetricPlugin {
public:
    QueueMetricPlugin(const SData& args, size_t maxQueueSize)
        : BedrockMetricPlugin(args, maxQueueSize)
    {
    }

    const string& getName() const override
    {
        return name;
    }

    vector<Metric> drain(size_t count)
    {
        return drainUpTo(count);
    }

    bool wait(Metric& metric, uint64_t timeoutMs)
    {
        return waitDequeue(metric, timeoutMs);
    }

private:
    const string name{"QueueTest"};
};

class RecordingMetricPlugin : public BedrockMetricPlugin {
public:
    explicit RecordingMetricPlugin(const SData& args) : BedrockMetricPlugin(args)
    {
    }

    const string& getName() const override
    {
        return name;
    }

    void record(Metric metric) override
    {
        metrics.emplace_back(std::move(metric));
    }

    vector<Metric> metrics;

private:
    const string name{"RecordingTest"};
};
}

struct MetricPluginTest : tpunit::TestFixture
{
    MetricPluginTest()
        : tpunit::TestFixture("MetricPlugin",
                              TEST(MetricPluginTest::boundedQueue),
                              TEST(MetricPluginTest::stopWakesWaiter),
                              TEST(MetricPluginTest::globalRouterLifetime),
                              TEST(MetricPluginTest::dualExporterDelivery))
    {
    }

    void boundedQueue()
    {
        // A one-item queue accepts its first observation and rejects the next,
        // so the drop counter increments while FIFO data remains intact.
        SData args;
        QueueMetricPlugin plugin(args, 1);

        // The first metric should queue successfully because capacity remains.
        ASSERT_TRUE(plugin.enqueue(Metric{.name = "first"}));

        // The second metric should be dropped because the queue limit is one.
        ASSERT_FALSE(plugin.enqueue(Metric{.name = "second"}));

        // Exactly one rejected enqueue should be reported as dropped.
        ASSERT_EQUAL((uint64_t) 1, plugin.droppedCount());

        // Draining should return only the queued metric even when two are
        // requested, and its content should match the first observation.
        vector<Metric> metrics = plugin.drain(2);
        ASSERT_EQUAL((size_t) 1, metrics.size());
        ASSERT_EQUAL("first", metrics[0].name);
    }

    void stopWakesWaiter()
    {
        // stop() must wake an idle exporter immediately and reject metrics that
        // would otherwise be stranded after its worker exits.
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

        // The waiting thread should wake without dequeuing nonexistent data.
        ASSERT_TRUE(finished);
        ASSERT_FALSE(dequeued);

        // Metrics submitted after stop should be rejected because no worker
        // remains to consume them.
        ASSERT_FALSE(plugin.enqueue(Metric{.name = "afterStop"}));
    }

    void globalRouterLifetime()
    {
        // Publishing a new router redirects future global observations, while
        // clearing it prevents dispatch to exporters during server teardown.
        SData args;
        auto firstPlugin = make_shared<RecordingMetricPlugin>(args);
        auto firstRouter = make_shared<BedrockMetricRouter>();
        firstRouter->addPlugin(firstPlugin);
        SetGlobalMetricRouter(firstRouter);
        GlobalRecordMetric(Metric{.name = "first"});

        // The initially published router should receive the first observation.
        ASSERT_EQUAL((size_t) 1, firstPlugin->metrics.size());

        auto secondPlugin = make_shared<RecordingMetricPlugin>(args);
        auto secondRouter = make_shared<BedrockMetricRouter>();
        secondRouter->addPlugin(secondPlugin);
        SetGlobalMetricRouter(secondRouter);

        GlobalRecordMetric(Metric{.name = "current"});

        // Replacing the router should leave the old exporter unchanged and
        // deliver subsequent observations only to the new exporter.
        ASSERT_EQUAL((size_t) 1, firstPlugin->metrics.size());
        ASSERT_EQUAL((size_t) 1, secondPlugin->metrics.size());

        SetGlobalMetricRouter(nullptr);
        GlobalRecordMetric(Metric{.name = "cleared"});

        // Clearing the router should leave both exporter counts unchanged.
        ASSERT_EQUAL((size_t) 1, secondPlugin->metrics.size());
        ASSERT_EQUAL((size_t) 1, firstPlugin->metrics.size());
    }

    void dualExporterDelivery()
    {
        // Fan-out gives each configured exporter its own copy of the same
        // observation, preserving its value for both output protocols.
        SData args;
        auto first = make_shared<RecordingMetricPlugin>(args);
        auto second = make_shared<RecordingMetricPlugin>(args);
        BedrockMetricRouter router;
        router.addPlugin(first);
        router.addPlugin(second);
        router.record(Metric{.name = "bedrock.test", .type = MetricType::Counter, .value = 2.5});

        // Both exporters should receive one copy, and fan-out must preserve
        // the original counter value.
        ASSERT_EQUAL((size_t) 1, first->metrics.size());
        ASSERT_EQUAL((size_t) 1, second->metrics.size());
        ASSERT_FLOAT_EQUAL(2.5, first->metrics[0].value);
        ASSERT_FLOAT_EQUAL(2.5, second->metrics[0].value);
    }
} __MetricPluginTest;
