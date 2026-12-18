# querious-distributed

Multi-stage distributed SQL query engine over Apache Arrow Flight, Substrait, and SWIM cluster gossip for Querious—playing the role of Apache DataFusion **Ballista** (`datafusion-ballista`) for scaling SQL execution across multiple worker nodes.

## Features

- **Worker nodes (`FlightWorkerNode`):** Wraps a `Querious::Session` behind an Arrow Flight gRPC service (`FlightWorkerService`) with stage execution, broadcast tables, shuffle buffers, TTL-based stage reaping, disk spilling, and optional TLS/auth.
- **Distributed planning & execution (`DistributedPlanner`, `DistributedCoordinator`):** Splits logical plans into partial/shuffle/final stages (`PartialAggregateBuilder`, `DistributedPlan`), ships SQL or Substrait Protobuf plans across `WorkerEndpoint`s, and merges streams in parallel via `FlightExchangeExec`.
- **Cluster-aware routing (`DistributedCoordinator.from_cluster`):** Automatically discovers healthy hot/cold/reduce workers from `querious-cluster` SWIM membership, supports health checks, retries, and partial-result tolerance.
- **Query frontend & result caching (`QueryFrontend`, `QueryResultCache`, `TimeRangeSplitter`):** Splits large time-range queries into aligned `TimeWindow` subqueries and caches repeatable window results.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-distributed:
    github: querious-cr/distributed
    branch: main
```

**Native prerequisites:** `libzstd-dev`, `pkg-config`, and `libssl-dev` (via `querious-flight` and `querious-cluster`).

## Quick Example

```crystal
require "querious-distributed"

worker = Querious::Distributed::FlightWorkerNode.new("worker-1", Querious::Session.new, host: "127.0.0.1", port: 0)
worker.start

coordinator = Querious::Distributed::DistributedCoordinator.new([worker.endpoint])
batches = coordinator.execute_distributed_sql("SELECT 1 + 2 AS total")
puts "Received #{batches.sum(&.row_count)} distributed row(s)"

batches.each(&.release)
coordinator.close
worker.stop
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
