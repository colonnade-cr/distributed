require "json"
require "../src/querious-distributed"

module DistributedBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult
    pool = Querious::Columnar::MemoryPool.new

    events_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("tenant_id", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("unused_blob", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])
    resources_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("tier", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])
    shipments_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("carrier", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])

    session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
    session.register_table("events", Querious::Distributed::SchemaOnlyTable.new(events_schema))
    session.register_table("resources", Querious::Distributed::SchemaOnlyTable.new(resources_schema))
    session.register_table("shipments", Querious::Distributed::SchemaOnlyTable.new(shipments_schema))

    logical_plans = [
      session.sql(
        "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt " \
        "FROM events WHERE tenant_id = 'acme' AND ts >= 1000 GROUP BY region HAVING SUM(amount) > 100.0 ORDER BY total DESC LIMIT 10"
      ).build,
      session.sql(
        "SELECT events.order_id, events.region, resources.tier " \
        "FROM events JOIN resources ON events.region = resources.region WHERE events.ts >= 1000 ORDER BY events.order_id ASC"
      ).build,
      session.sql(
        "SELECT events.order_id, events.amount, shipments.carrier " \
        "FROM events INNER JOIN shipments ON events.order_id = shipments.order_id WHERE events.tenant_id = 'acme'"
      ).build,
      session.sql(
        "SELECT region, amount, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) AS rn " \
        "FROM events WHERE tenant_id = 'acme' ORDER BY region ASC, rn ASC"
      ).build,
    ]

    planner = Querious::Distributed::DistributedPlanner.new

    # 1. DistributedPlanner splitting 1,000 SQL aggregate/join/window logical plans
    sink = 0_i64
    results << measure("distributed_plan_split_1k", 1_000_i64, "plans/s", warmup: 2, iterations: 10) do
      local = 0_i64
      1_000.times do |i|
        dplan = planner.plan(logical_plans[i & 3])
        local += dplan.stage_kind.value.to_i64
      end
      sink += local
    end

    # 2. QueryResultCache: 10k LRU lookups + retains
    cache_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("total", Querious::Columnar::DataType.float64, nullable: false),
    ])
    seed_batch = Querious::Columnar::RecordBatch.new(cache_schema, [
      Querious::Columnar::Utf8ViewArray.from_values(["us-east", "us-west", "eu-west", "ap-south"], pool: pool),
      Querious::Columnar::Float64Array.from_values([100.5, 240.0, 88.25, 312.75], pool: pool),
    ] of Querious::Columnar::ColumnArray)

    cache = Querious::Distributed::QueryResultCache.new(max_bytes: 64_i64 * 1024 * 1024)
    now_ns = Time.utc.to_unix_ns.to_i64
    hour_ns = 3_600_000_000_000_i64
    keys = Array(Querious::Distributed::QueryCacheKey).new(64) do |i|
      bucket_end = now_ns - (i + 2).to_i64 * hour_ns
      bucket_start = bucket_end - hour_ns
      Querious::Distributed::QueryCacheKey.new(
        tenant_id: "tenant-#{i & 7}",
        normalized_query_hash: (0x9E3779B97F4A7C15_u64 &+ i.to_u64),
        bucket_start_ns: bucket_start,
        bucket_end_ns: bucket_end,
      )
    end

    begin
      keys.each do |k|
        inserted = cache.put(k, cache_schema, [seed_batch], now_ns: now_ns)
        raise "Failed to populate QueryResultCache" unless inserted
      end

      results << measure("result_cache_10k_hits", 10_000_i64, "ops/s", warmup: 2, iterations: 12) do
        hits = 0_i64
        10_000.times do |i|
          entry = cache.get(keys[i & 63])
          if entry
            _sch, batches = entry
            hits += batches[0].row_count
            batches.each(&.release)
          end
        end
        raise "Cache miss during hit benchmark: #{hits}" unless hits == 40_000_i64
        sink += hits
      end
    ensure
      cache.close
      seed_batch.release
    end

    raise "unreachable" if sink == 0_i64

    report = BenchReport.new("querious-distributed", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

DistributedBench.run
