#include "BedrockMetrics.h"
#include <iomanip>
#include <sstream>

namespace {
map<uint64_t, weak_ptr<BedrockMetricRouter>> g_routers;
mutex g_routerMutex;
mutex g_gaugeMutex;
uint64_t g_routerToken{0};

const vector<uint64_t> HISTOGRAM_BUCKETS = {
    1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000
};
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

uint64_t SetGlobalMetricRouter(const shared_ptr<BedrockMetricRouter>& router)
{
    lock_guard<mutex> lock(g_routerMutex);
    uint64_t token = ++g_routerToken;
    g_routers.emplace(token, router);
    return token;
}

void ClearGlobalMetricRouter(uint64_t token)
{
    lock_guard<mutex> lock(g_routerMutex);
    g_routers.erase(token);
}

void GlobalRecordMetric(const Metric& metric)
{
    shared_ptr<BedrockMetricRouter> router;
    {
        lock_guard<mutex> lock(g_routerMutex);
        while (!g_routers.empty() && !(router = g_routers.rbegin()->second.lock())) {
            g_routers.erase(prev(g_routers.end()));
        }
    }
    if (router) {
        router->record(metric);
    }
}

void GlobalRecordGauge(const string& name, const atomic<int64_t>& value)
{
    lock_guard<mutex> lock(g_gaugeMutex);
    GlobalRecordMetric(Metric{.name = name, .type = MetricType::Gauge, .value = (uint64_t)value.load()});
}

string PrometheusMetricRegistry::_sanitizeName(const string& name)
{
    string result;
    result.reserve(name.size());
    for (char c : name) {
        bool valid = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                     (c >= '0' && c <= '9') || c == '_' || c == ':';
        result.push_back(valid ? c : '_');
    }
    if (result.empty() || (result[0] >= '0' && result[0] <= '9')) {
        result.insert(result.begin(), '_');
    }
    return result;
}

string PrometheusMetricRegistry::_escapeLabelValue(const string& value)
{
    string result;
    for (char c : value) {
        if (c == '\\' || c == '"') {
            result.push_back('\\');
        }
        result += c == '\n' ? "\\n" : string(1, c);
    }
    return result;
}

string PrometheusMetricRegistry::_sanitizeLabelName(const string& name)
{
    string result = _sanitizeName(name);
    replace(result.begin(), result.end(), ':', '_');
    return result + "_" + _hashSuffix(name);
}

string PrometheusMetricRegistry::_hashSuffix(const string& value)
{
    uint64_t hash = 1469598103934665603ULL;
    for (unsigned char c : value) {
        hash ^= c;
        hash *= 1099511628211ULL;
    }
    ostringstream output;
    output << hex << hash;
    return output.str();
}

string PrometheusMetricRegistry::_seriesKey(const Metric& metric)
{
    vector<pair<string, string>> tags = metric.tags;
    sort(tags.begin(), tags.end());
    auto append = [](string& key, const string& value) {
        key += to_string(value.size()) + ":" + value;
    };
    string key;
    append(key, metric.name);
    append(key, to_string(static_cast<int>(metric.type)));
    for (const auto& tag : tags) {
        append(key, tag.first);
        append(key, tag.second);
    }
    return key;
}

string PrometheusMetricRegistry::_labels(const vector<pair<string, string>>& tags, const string& extra)
{
    if (tags.empty() && extra.empty()) {
        return "";
    }
    vector<string> labels;
    labels.reserve(tags.size() + !extra.empty());
    for (const auto& tag : tags) {
        labels.emplace_back(tag.first + "=\"" + _escapeLabelValue(tag.second) + "\"");
    }
    if (!extra.empty()) {
        labels.emplace_back(extra);
    }
    return "{" + SComposeList(labels) + "}";
}

void PrometheusMetricRegistry::record(const Metric& metric)
{
    lock_guard<mutex> lock(_mutex);
    string key = _seriesKey(metric);
    auto [it, inserted] = _series.try_emplace(key);
    Series& series = it->second;
    if (inserted) {
        series.type = metric.type;
        series.renderedName = _sanitizeName(metric.name);
        if (metric.type == MetricType::Counter && !SEndsWith(series.renderedName, "_total")) {
            series.renderedName += "_total";
        }
        string owner = metric.name + "\n" + to_string(static_cast<int>(metric.type));
        auto outputNames = [&](const string& name) {
            if (metric.type == MetricType::Histogram || metric.type == MetricType::Timing ||
                metric.type == MetricType::Distribution) {
                return vector<string>{name, name + "_bucket", name + "_sum", name + "_count"};
            }
            return vector<string>{name};
        };
        string baseRenderedName = series.renderedName;
        size_t collision = 0;
        while (true) {
            bool nameCollision = false;
            for (const string& outputName : outputNames(series.renderedName)) {
                auto renderedOwner = _renderedNameOwners.find(outputName);
                nameCollision = nameCollision ||
                                (renderedOwner != _renderedNameOwners.end() && renderedOwner->second != owner);
            }
            if (!nameCollision) {
                break;
            }
            series.renderedName = baseRenderedName + "_" + _hashSuffix(owner + to_string(++collision));
        }
        for (const string& outputName : outputNames(series.renderedName)) {
            _renderedNameOwners.emplace(outputName, owner);
        }

        vector<pair<string, string>> tags = metric.tags;
        sort(tags.begin(), tags.end());
        set<string> usedTagNames;
        for (const auto& tag : tags) {
            string tagName = _sanitizeLabelName(tag.first);
            if ((metric.type == MetricType::Histogram || metric.type == MetricType::Timing ||
                 metric.type == MetricType::Distribution) && tag.first == "le") {
                tagName = "metric_le_" + _hashSuffix(tag.first);
            }
            string baseTagName = tagName;
            size_t collision = 0;
            while (!usedTagNames.emplace(tagName).second) {
                tagName = baseTagName + "_" + _hashSuffix(tag.first + to_string(++collision));
            }
            series.tags.emplace_back(tagName, tag.second);
        }
        series.buckets.resize(HISTOGRAM_BUCKETS.size());
    }

    switch (metric.type) {
        case MetricType::Counter:
            series.value += metric.sampleRate > 0 ? metric.value / metric.sampleRate : metric.value;
            break;
        case MetricType::Gauge:
            series.value = metric.value;
            break;
        case MetricType::Set:
            series.setValues.insert(metric.value);
            series.value = series.setValues.size();
            break;
        case MetricType::Histogram:
        case MetricType::Timing:
        case MetricType::Distribution:
            series.count++;
            series.sum += metric.value;
            for (size_t i = 0; i < HISTOGRAM_BUCKETS.size(); i++) {
                if (metric.value <= HISTOGRAM_BUCKETS[i]) {
                    series.buckets[i]++;
                }
            }
            break;
    }
}

string PrometheusMetricRegistry::render() const
{
    map<string, Series> seriesSnapshot;
    {
        lock_guard<mutex> lock(_mutex);
        seriesSnapshot = _series;
    }
    ostringstream output;
    output << setprecision(17);
    set<string> emittedTypes;
    for (const auto& pair : seriesSnapshot) {
        const Series& series = pair.second;
        string name = series.renderedName;
        string type;
        if (series.type == MetricType::Counter) {
            type = "counter";
        } else if (series.type == MetricType::Histogram || series.type == MetricType::Timing ||
                   series.type == MetricType::Distribution) {
            type = "histogram";
        } else {
            type = "gauge";
        }
        if (emittedTypes.emplace(name).second) {
            output << "# TYPE " << name << " " << type << "\n";
        }
        if (type == "histogram") {
            for (size_t i = 0; i < HISTOGRAM_BUCKETS.size(); i++) {
                output << name << "_bucket" << _labels(series.tags, "le=\"" + SToStr(HISTOGRAM_BUCKETS[i]) + "\"")
                       << " " << series.buckets[i] << "\n";
            }
            output << name << "_bucket" << _labels(series.tags, "le=\"+Inf\"") << " " << series.count << "\n";
            output << name << "_sum" << _labels(series.tags) << " " << series.sum << "\n";
            output << name << "_count" << _labels(series.tags) << " " << series.count << "\n";
        } else {
            output << name << _labels(series.tags) << " " << series.value << "\n";
        }
    }
    return output.str();
}
