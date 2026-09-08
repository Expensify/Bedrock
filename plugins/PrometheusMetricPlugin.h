#pragma once
#include "BedrockMetricPlugin.h"
#include <set>

// Converts event-style metric observations into the cumulative snapshot model
// expected by Prometheus scrapers.
class PrometheusMetricRegistry {
  public:
    // Merge one observation into its counter, gauge, set, or histogram series.
    void record(const Metric& metric);

    // Return a stable snapshot in Prometheus text exposition format.
    string render() const;

  private:
    // Stores both scalar state and histogram/set state so every MetricType can
    // be represented without changing the generic Metric model.
    struct Series {
        string renderedName;
        MetricType type;
        vector<pair<string, string>> tags;
        double value{0};
        double sum{0};
        uint64_t count{0};
        vector<uint64_t> buckets;
        set<double> setValues;
    };

    // Normalize identifiers and escape label values according to the
    // Prometheus text exposition grammar at the exporter boundary.
    static string _sanitizeName(const string& name);
    static string _sanitizeLabelName(const string& name);
    static string _escapeLabelValue(const string& value);
    static string _seriesKey(const Metric& metric);
    static string _labels(const vector<pair<string, string>>& tags, const string& extra = "");

    // Scrapes copy a snapshot under this lock and serialize after releasing it,
    // keeping metric recording pauses short.
    mutable mutex _registryMutex;
    map<string, Series> _series;
};

class PrometheusMetricPlugin : public BedrockMetricPlugin {
  public:
    explicit PrometheusMetricPlugin(const SData& args);

    const string& getName() const override;
    void record(Metric metric) override;
    string getPort() override;
    uint64_t getPortRequestTimeoutMs() const override;
    void onPortAccept(STCPManager::Socket* socket) override;
    void onPortRecv(STCPManager::Socket* socket, SData& request) override;

  private:
    // Prometheus text exposition format version advertised in Content-Type.
    static constexpr auto EXPOSITION_VERSION = "0.0.4";

    // Bound request receipt and writes so a stalled scraper cannot hold a
    // socket thread forever.
    static constexpr uint64_t PORT_TIMEOUT_MS = 5'000;

    string _listenHostPort;
    PrometheusMetricRegistry _registry;
    static const string name;
};

extern "C" BedrockMetricPlugin* BEDROCK_METRIC_PLUGIN_REGISTER_PROMETHEUS(const SData& args);
