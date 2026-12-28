# colonnade-distributed

Multi-stage distributed SQL query engine over Apache Arrow Flight, Substrait, and SWIM cluster gossip for Colonnade—playing the role of Apache DataFusion **Ballista** (`datafusion-ballista`) for scaling SQL execution across multiple worker nodes.

Built on [`arrow-cr/arrow-flight`](https://github.com/arrow-cr/arrow-flight), [`colonnade-cr/substrait`](https://github.com/colonnade-cr/substrait), and [`colonnade-cr/cluster`](https://github.com/colonnade-cr/cluster).

## Features

- **Worker nodes (`FlightWorkerNode`, `FlightWorkerService`):** Wraps a `Colonnade::Session` behind an Apache Arrow Flight HTTP/2 gRPC service with multi-stage execution, broadcast tables, hash-partitioned shuffle buffers, TTL-based stage reaping, disk spilling, and optional TLS/authentication.
- **Automatic multi-stage planning (`DistributedPlanner`, `DistributedPlan`, `PartialAggregateBuilder`):** Optimizes and decomposes SQL / `LogicalPlan` trees into partial/final aggregates, local/global Top-N, broadcast & hash-partitioned joins, streaming k-way merge-sort (`KWayMergeSortExec`), distributed windows, set operations, and distinct stages.
- **Cluster-aware execution (`DistributedCoordinator`, `FlightExchangeExec`):** Ships SQL or Substrait Protobuf stages across static `WorkerEndpoint`s or live `colonnade-cluster` SWIM peers (`DistributedCoordinator.from_cluster`), shards cold storage splits (`assign_cold_splits`, `SplitFilterableTable`), and supports health checks, retries, and partial-result warnings.
- **Query frontend & result caching (`QueryFrontend`, `QueryResultCache`, `TimeRangeSplitter`):** Splits large time-range queries into interval-aligned `TimeWindow` subqueries, executes sub-windows in parallel, and caches immutable historical buckets in a thread-safe byte-bounded LRU cache.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  colonnade-distributed:
    github: colonnade-cr/distributed
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `arrow-flight` and `colonnade-cluster`).

## Quick Example

```crystal
require "colonnade-distributed"

worker = Colonnade::Distributed::FlightWorkerNode.new(
  "worker-1",
  Colonnade::Session.new,
  host: "127.0.0.1",
  port: 0,
)
worker.start

coordinator = Colonnade::Distributed::DistributedCoordinator.new([worker.endpoint])
begin
  batches = coordinator.execute_distributed_sql("SELECT 1 + 2 AS total")
  puts "Received #{batches.sum(&.row_count)} distributed row(s)"
  batches.each(&.release)
ensure
  coordinator.close
  worker.stop
end
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT
