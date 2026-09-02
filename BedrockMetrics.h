#pragma once
#include "BedrockMetricPlugin.h"
#include <set>

class BedrockMetricRouter {
  public:
    void addPlugin(const shared_ptr<BedrockMetricPlugin>& plugin);
    void record(const Metric& metric) const;

  private:
    vector<shared_ptr<BedrockMetricPlugin>> _plugins;
};

class PrometheusMetricRegistry {
  public:
    void record(const Metric& metric);
    string render() const;

  private:
    struct Series {
        string renderedName;
        MetricType type;
        vector<pair<string, string>> tags;
        double value{0};
        double sum{0};
        uint64_t count{0};
        vector<uint64_t> buckets;
        set<uint64_t> setValues;
    };

    static string _sanitizeName(const string& name);
    static string _sanitizeLabelName(const string& name);
    static string _escapeLabelValue(const string& value);
    static string _hashSuffix(const string& value);
    static string _seriesKey(const Metric& metric);
    static string _labels(const vector<pair<string, string>>& tags, const string& extra = "");

    mutable mutex _mutex;
    map<string, Series> _series;
    map<string, string> _renderedNameOwners;
};

// Register a router for metric observations emitted outside BedrockServer. The
// token prevents one server from unregistering a newer server's router.
uint64_t SetGlobalMetricRouter(const shared_ptr<BedrockMetricRouter>& router);
void ClearGlobalMetricRouter(uint64_t token);

void GlobalRecordMetric(const Metric& metric);
void GlobalRecordGauge(const string& name, const atomic<int64_t>& value);
