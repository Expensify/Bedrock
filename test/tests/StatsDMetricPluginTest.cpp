#include <plugins/StatsDMetricPlugin.h>
#include <test/lib/BedrockTester.h>

struct StatsDMetricPluginTest : tpunit::TestFixture {
    StatsDMetricPluginTest()
      : tpunit::TestFixture("StatsDMetricPlugin",
                            TEST(StatsDMetricPluginTest::formatsTypes),
                            TEST(StatsDMetricPluginTest::formatsTagsAndSampling)) {}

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
} __StatsDMetricPluginTest;
