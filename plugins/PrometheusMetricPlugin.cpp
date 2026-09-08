#include "plugins/PrometheusMetricPlugin.h"
#include <iomanip>
#include <sstream>
#include <sys/socket.h>
#include <sys/time.h>

const string PrometheusMetricPlugin::name("Prometheus");

namespace {
// Timings are emitted in milliseconds by Bedrock, so these boundaries retain
// the existing units while covering sub-millisecond through slow requests.
const vector<uint64_t> HISTOGRAM_BUCKETS = {
    1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000
};

bool setSocketSendTimeout(STCPManager::Socket* socket, uint64_t timeoutMs)
{
    timeval timeout{
        .tv_sec = (time_t)(timeoutMs / 1000),
        .tv_usec = (suseconds_t)((timeoutMs % 1000) * 1000),
    };
    return setsockopt(socket->s, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0;
}
}

string PrometheusMetricRegistry::_sanitizeName(const string& name)
{
    // Prometheus metric names allow ASCII letters, digits, underscores, and
    // colons, but cannot begin with a digit. Replace unsupported characters so
    // Bedrock method lines remain valid exposition identifiers.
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
    // Prometheus label values are quoted strings where backslashes, quotes,
    // and newlines must be escaped or the entire scrape becomes invalid.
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
    // Label names use the metric-name character set without colons.
    string result = _sanitizeName(name);
    replace(result.begin(), result.end(), ':', '_');
    return result;
}

string PrometheusMetricRegistry::_seriesKey(const Metric& metric)
{
    // Prometheus identifies a series by metric name and its complete label
    // set. Sorting makes that identity independent of caller tag order.
    vector<pair<string, string>> tags = metric.tags;
    sort(tags.begin(), tags.end());
    // Length-prefix each value so arbitrary tag content cannot make two raw
    // series share an aggregation key.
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
    // Histogram buckets add an exporter-generated `le` label to the metric's
    // normalized labels; scalar samples call this without an extra label.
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
    return "{" + SComposeList(labels, ",") + "}";
}

void PrometheusMetricRegistry::record(const Metric& metric)
{
    lock_guard<mutex> lock(_registryMutex);
    string key = _seriesKey(metric);
    auto [it, inserted] = _series.try_emplace(key);
    Series& series = it->second;
    if (inserted) {
        series.type = metric.type;
        series.renderedName = _sanitizeName(metric.name);
        if (metric.type == MetricType::Counter && !SEndsWith(series.renderedName, "_total")) {
            series.renderedName += "_total";
        } else if (metric.type == MetricType::Timing && !SEndsWith(series.renderedName, "_seconds")) {
            series.renderedName += "_seconds";
        }

        // Normalize labels once when the series is created. Duplicate labels
        // receive a numeric suffix so each rendered label set remains valid.
        vector<pair<string, string>> tags = metric.tags;
        sort(tags.begin(), tags.end());
        set<string> usedTagNames;
        for (const auto& tag : tags) {
            string tagName = _sanitizeLabelName(tag.first);
            if ((metric.type == MetricType::Histogram || metric.type == MetricType::Timing ||
                 metric.type == MetricType::Distribution) && tag.first == "le") {
                tagName = "metric_le";
            }
            string baseTagName = tagName;
            size_t tagCollision = 0;
            while (!usedTagNames.emplace(tagName).second) {
                tagName = baseTagName + "_" + to_string(++tagCollision);
            }
            series.tags.emplace_back(tagName, tag.second);
        }
        series.buckets.resize(HISTOGRAM_BUCKETS.size());
    }

    switch (metric.type) {
        // Counters accumulate observations while gauges retain only the latest
        // value. Sets expose cardinality, and timing-like values share the
        // histogram representation expected by Prometheus.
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
    // Copy under the registry lock, then perform potentially large string
    // formatting without delaying command threads that are recording metrics.
    map<string, Series> seriesSnapshot;
    {
        lock_guard<mutex> lock(_registryMutex);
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
                double bucketBoundary = HISTOGRAM_BUCKETS[i];
                if (series.type == MetricType::Timing) {
                    bucketBoundary /= 1000.0;
                }
                ostringstream boundary;
                boundary << setprecision(15) << bucketBoundary;
                output << name << "_bucket" << _labels(series.tags, "le=\"" + boundary.str() + "\"")
                       << " " << series.buckets[i] << "\n";
            }
            output << name << "_bucket" << _labels(series.tags, "le=\"+Inf\"") << " " << series.count << "\n";
            double sum = series.type == MetricType::Timing ? series.sum / 1000.0 : series.sum;
            if (series.type == MetricType::Timing) {
                ostringstream formattedSum;
                formattedSum << setprecision(15) << sum;
                output << name << "_sum" << _labels(series.tags) << " " << formattedSum.str() << "\n";
            } else {
                output << name << "_sum" << _labels(series.tags) << " " << sum << "\n";
            }
            output << name << "_count" << _labels(series.tags) << " " << series.count << "\n";
        } else {
            output << name << _labels(series.tags) << " " << series.value << "\n";
        }
    }
    return output.str();
}

extern "C" BedrockMetricPlugin* BEDROCK_METRIC_PLUGIN_REGISTER_PROMETHEUS(const SData& args)
{
    return new PrometheusMetricPlugin(args);
}

PrometheusMetricPlugin::PrometheusMetricPlugin(const SData& args)
  : BedrockMetricPlugin(args), _listenHostPort(args["-prometheusServer"])
{
    if (_listenHostPort.empty()) {
        SERROR("Prometheus metric plugin requires -prometheusServer");
    }
}

const string& PrometheusMetricPlugin::getName() const
{
    return name;
}

void PrometheusMetricPlugin::record(Metric metric)
{
    if (!isStopping()) {
        _registry.record(metric);
    }
}

string PrometheusMetricPlugin::getPort()
{
    return _listenHostPort;
}

uint64_t PrometheusMetricPlugin::getPortRequestTimeoutMs() const
{
    return PORT_TIMEOUT_MS;
}

void PrometheusMetricPlugin::onPortAccept(STCPManager::Socket* socket)
{
    if (!setSocketSendTimeout(socket, PORT_TIMEOUT_MS)) {
        SWARN("Unable to set Prometheus socket write timeout");
        socket->shutdown(STCPManager::Socket::CLOSED);
    }
}

void PrometheusMetricPlugin::onPortRecv(STCPManager::Socket* socket, SData&)
{
    if (!socket->recvBuffer.startsWithHTTPRequest()) {
        SHMMM("Prometheus listener received a non-HTTP request");
        return;
    }

    SData httpRequest;
    int requestSize = httpRequest.deserialize(socket->recvBuffer);
    if (!requestSize) {
        return;
    }
    socket->recvBuffer.consumeFront(requestSize);

    SData response;
    // Prometheus scrapers send an HTTP request line such as
    // `GET /metrics HTTP/1.1`; a bare Bedrock command is not accepted here.
    if (SStartsWith(httpRequest.methodLine, "GET /metrics ")) {
        response.methodLine = "HTTP/1.1 200 OK";
        response["Content-Type"] = "text/plain; version="s + EXPOSITION_VERSION + "; charset=utf-8";
        response.content = _registry.render();
    } else if (SStartsWith(httpRequest.methodLine, "GET ")) {
        response.methodLine = "HTTP/1.1 404 Not Found";
    } else {
        response.methodLine = "HTTP/1.1 405 Method Not Allowed";
        // Advertise the only method supported by this read-only endpoint.
        response["Allow"] = "GET";
    }
    response["Connection"] = "close";
    string serializedResponse = response.serialize();
    uint64_t deadline = socket->openTime + PORT_TIMEOUT_MS * STIME_US_PER_MS;
    uint64_t now = STimeNow();
    if (now >= deadline) {
        socket->shutdown(STCPManager::Socket::CLOSED);
        return;
    }
    if (!setSocketSendTimeout(socket, (deadline - now + STIME_US_PER_MS - 1) / STIME_US_PER_MS)) {
        socket->shutdown(STCPManager::Socket::CLOSED);
        return;
    }
    socket->send(serializedResponse);
    while (!socket->sendBufferEmpty()) {
        now = STimeNow();
        if (now >= deadline ||
            !setSocketSendTimeout(socket, (deadline - now + STIME_US_PER_MS - 1) / STIME_US_PER_MS)) {
            break;
        }
        size_t before = socket->sendBufferCopy().size();
        if (!socket->send() || socket->sendBufferCopy().size() >= before) {
            break;
        }
    }
    socket->shutdown(STCPManager::Socket::CLOSED);
}
