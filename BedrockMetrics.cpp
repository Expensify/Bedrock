#include "BedrockMetrics.h"

namespace {
// SQLite emits metrics without a BedrockServer reference. Publish the current
// router atomically so those hot paths neither lock nor own server lifetime.
shared_ptr<BedrockMetricRouter> g_router;
}

void BedrockMetricRouter::addPlugin(const shared_ptr<BedrockMetricPlugin>& plugin)
{
    _plugins.emplace_back(plugin);
}

void BedrockMetricRouter::record(const Metric& metric) const
{
    for (const auto& plugin : _plugins) {
        plugin->record(metric);
    }
}

void SetGlobalMetricRouter(const shared_ptr<BedrockMetricRouter>& router)
{
    atomic_store(&g_router, router);
}

void GlobalRecordMetric(const Metric& metric)
{
    shared_ptr<BedrockMetricRouter> router = atomic_load(&g_router);
    if (router) {
        router->record(metric);
    }
}

string MetricCommandName(const SData& request)
{
    string command = request.getVerb();
    return command.substr(0, command.find(':'));
}
