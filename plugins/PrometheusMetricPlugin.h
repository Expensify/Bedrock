#pragma once
#include "BedrockMetricPlugin.h"
#include "BedrockMetrics.h"

class PrometheusMetricPlugin : public BedrockMetricPlugin {
  public:
    explicit PrometheusMetricPlugin(const SData& args);

    const string& getName() const override;
    void record(Metric metric) override;
    string getPort() override;
    uint64_t getPortReadTimeoutMs() const override;
    void onPortAccept(STCPManager::Socket* socket) override;
    void onPortRecv(STCPManager::Socket* socket, SData& request) override;

  private:
    string _listenHostPort;
    PrometheusMetricRegistry _registry;
    static const string name;
};

extern "C" BedrockMetricPlugin* BEDROCK_METRIC_PLUGIN_REGISTER_PROMETHEUS(const SData& args);
