#pragma once
#include "BedrockMetricPlugin.h"
// Fans each observation out to all configured exporters. Shared ownership lets
// observations already in flight finish safely while Bedrock shuts down.
class BedrockMetricRouter {
  public:
    // Add an exporter before the router is published globally.
    void addPlugin(const shared_ptr<BedrockMetricPlugin>& plugin);

    // Deliver one observation to every configured exporter.
    void record(const Metric& metric) const;

  private:
    vector<shared_ptr<BedrockMetricPlugin>> _plugins;
};

// Register or clear the single server's router for observations emitted from
// SQLite code that does not have a BedrockServer reference.
void SetGlobalMetricRouter(const shared_ptr<BedrockMetricRouter>& router);

void GlobalRecordMetric(const Metric& metric);

// Return only the canonical command verb, excluding HTTP paths and shorthand
// command content such as `Query:<sql>`.
string MetricCommandName(const SData& request);
