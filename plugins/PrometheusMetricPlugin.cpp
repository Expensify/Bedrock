#include "plugins/PrometheusMetricPlugin.h"
#include <sys/socket.h>
#include <sys/time.h>

const string PrometheusMetricPlugin::name("Prometheus");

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

uint64_t PrometheusMetricPlugin::getPortReadTimeoutMs() const
{
    return 5'000;
}

void PrometheusMetricPlugin::onPortAccept(STCPManager::Socket* socket)
{
    timeval timeout{.tv_sec = 5, .tv_usec = 0};
    setsockopt(socket->s, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
}

void PrometheusMetricPlugin::onPortRecv(STCPManager::Socket* socket, SData&)
{
    if (!socket->recvBuffer.startsWithHTTPRequest()) {
        return;
    }

    SData httpRequest;
    int requestSize = httpRequest.deserialize(socket->recvBuffer);
    if (!requestSize) {
        return;
    }
    socket->recvBuffer.consumeFront(requestSize);

    SData response;
    if (SStartsWith(httpRequest.methodLine, "GET /metrics ")) {
        response.methodLine = "HTTP/1.1 200 OK";
        response["Content-Type"] = "text/plain; version=0.0.4; charset=utf-8";
        response.content = _registry.render();
    } else if (SStartsWith(httpRequest.methodLine, "GET ")) {
        response.methodLine = "HTTP/1.1 404 Not Found";
    } else {
        response.methodLine = "HTTP/1.1 405 Method Not Allowed";
        response["Allow"] = "GET";
    }
    response["Connection"] = "close";
    socket->send(response.serialize());
    while (!socket->sendBufferEmpty()) {
        size_t before = socket->sendBufferCopy().size();
        if (!socket->send() || socket->sendBufferCopy().size() >= before) {
            break;
        }
    }
    socket->shutdown(STCPManager::Socket::CLOSED);
}
