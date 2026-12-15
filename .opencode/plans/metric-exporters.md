# Metric Exporters Implementation Plan

1. Align the worktree with `origin/cole/metric-plugins` and verify the reviewed implementation is checked out.
2. Replace the unsafe process-global callback with a mutex-protected, lifetime-safe shared metric router. Clear registrations before server teardown and prevent metrics from targeting a destroyed `BedrockServer`.
3. Introduce shared metric aggregation that preserves StatsD event delivery while maintaining Prometheus-compatible cumulative counters, gauges, and timing histograms.
4. Correct source semantics for queue and transaction measurements. Emit queue depths after enqueue and dequeue, including zero, rename the incorrectly named blocking dequeue counter, and update stateful gauges on both increment and decrement paths.
5. Extend metric plugins with listener hooks and integrate those listeners into Bedrock's existing port lifecycle, polling, connection ownership, and shutdown behavior.
6. Implement `PrometheusMetricPlugin` alongside `StatsDMetricPlugin`, configured through `-metricPlugins` and `-prometheusServer`, serving Prometheus text exposition from `GET /metrics`.
7. Harden StatsD configuration and lifecycle, retain bounded batching/drop accounting, document exporter options, and remove per-observation debug logging.
8. Add unit and integration coverage for the metric core, StatsD exporter, Prometheus exporter, concurrent lifecycle behavior, and simultaneous exporter operation.

Test execution is intentionally excluded because the required Bedrock/Auth build and test environment is unavailable in this worktree.
