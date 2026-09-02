# Expensify/Bedrock/

This public repo contains the Bedrock database server.  For more
information on what that is, please see http://bedrockdb.com.  The
directories in this repo include:

* `/` - Contains the main Bedrock source
* `/docs` - Source for the public website (hosted via GitHub Pages): http://bedrockdb.com
* `/libstuff` - A general purpose C++ framework for cross-platform application development
* `/mbedtls` - The mbed TLS from here: https://tls.mbed.org/
* `/plugins` - The various plugins provided "out of the box" to Bedrock
* `/sqlitecluster` - The distributed transaction framework built atop sqlite: http://sqlite.org

## Metrics exporters

Bedrock can publish the same metric observations to multiple exporters with the
`-metricPlugins` option. For example, enable both built-in exporters with:

```
-metricPlugins statsd,prometheus -statsdServer 127.0.0.1:8125 -prometheusServer 127.0.0.1:9100
```

StatsD sends bounded UDP batches to `-statsdServer`; its maximum datagram size
defaults to 1400 bytes and can be changed with `-statsdMaxDatagramBytes`.
Prometheus serves `GET /metrics` on `-prometheusServer` using the Prometheus
text exposition format. The Prometheus listener defaults to loopback only.
