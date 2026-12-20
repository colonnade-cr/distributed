require "../src/querious-distributed"

include Querious

# ---------------------------------------------------------------------------
# Helpers & Differential Row Comparison
# ---------------------------------------------------------------------------

alias CellValue = Int64 | UInt64 | Float64 | Bool | String | Nil

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def extract_rows(batches : Array(Columnar::RecordBatch)) : Array(Array(CellValue))
  rows = [] of Array(CellValue)
  batches.each do |batch|
    sel = batch.selection
    batch.row_count.times do |logical_r|
      r = sel ? sel[logical_r].to_i32 : logical_r
      row = Array(CellValue).new(batch.column_count) do |c|
        col = batch[c]
        if col.null?(r)
          nil.as(CellValue)
        else
          case col
          when Columnar::Int8Array     then col.raw_value(r).to_i64.as(CellValue)
          when Columnar::Int16Array    then col.raw_value(r).to_i64.as(CellValue)
          when Columnar::Int32Array    then col.raw_value(r).to_i64.as(CellValue)
          when Columnar::Int64Array    then col.raw_value(r).as(CellValue)
          when Columnar::UInt8Array    then col.raw_value(r).to_u64.as(CellValue)
          when Columnar::UInt16Array   then col.raw_value(r).to_u64.as(CellValue)
          when Columnar::UInt32Array   then col.raw_value(r).to_u64.as(CellValue)
          when Columnar::UInt64Array   then col.raw_value(r).as(CellValue)
          when Columnar::Float32Array  then col.raw_value(r).to_f64.as(CellValue)
          when Columnar::Float64Array  then col.raw_value(r).as(CellValue)
          when Columnar::BooleanArray  then col.raw_value(r).as(CellValue)
          when Columnar::Utf8ViewArray then String.new(col.raw_bytes(r)).as(CellValue)
          else
            raise "Unsupported column array type: #{col.class}"
          end
        end
      end
      rows << row
    end
  end
  rows
end

def cell_sort_key(v : CellValue) : String
  case v
  when Nil     then "0:"
  when Bool    then "1:#{v ? "1" : "0"}"
  when Int64   then sprintf("2:%+021d", v)
  when UInt64  then sprintf("3:%020d", v)
  when Float64 then v.nan? ? "4:NaN" : sprintf("4:%+022.6f", v)
  when String  then "5:#{v}"
  else              "6:#{v}"
  end
end

def row_sort_key(row : Array(CellValue)) : String
  row.map { |c| cell_sort_key(c) }.join("\0")
end

def cells_equal?(a : CellValue, b : CellValue, tol : Float64 = 1e-6) : Bool
  return true if a.nil? && b.nil?
  return false if a.nil? || b.nil?

  if a.is_a?(Float64) && b.is_a?(Float64)
    return true if a.nan? && b.nan?
    return true if a == b
    scale = Math.max(1.0, Math.max(a.abs, b.abs))
    return (a - b).abs <= tol * scale
  end

  if a.is_a?(Int64) && b.is_a?(Float64)
    return (a.to_f64 - b).abs <= tol * Math.max(1.0, b.abs)
  end
  if a.is_a?(Float64) && b.is_a?(Int64)
    return (a - b.to_f64).abs <= tol * Math.max(1.0, a.abs)
  end

  a == b
end

def rows_equal?(a : Array(CellValue), b : Array(CellValue), tol : Float64 = 1e-6) : Bool
  return false unless a.size == b.size
  a.size.times do |i|
    return false unless cells_equal?(a[i], b[i], tol)
  end
  true
end

def compare_results!(
  label : String,
  sql : String,
  expected : Array(Array(CellValue)),
  actual : Array(Array(CellValue)),
  ordered : Bool,
) : Nil
  if expected.size != actual.size
    raise "DIFF [#{label}] row count mismatch: expected=#{expected.size}, actual=#{actual.size}\nSQL: #{sql}\nExpected: #{expected.first(5).inspect}\nActual:   #{actual.first(5).inspect}"
  end

  exp_cmp = ordered ? expected : expected.sort_by { |r| row_sort_key(r) }
  act_cmp = ordered ? actual : actual.sort_by { |r| row_sort_key(r) }

  exp_cmp.size.times do |i|
    unless rows_equal?(exp_cmp[i], act_cmp[i])
      raise "DIFF [#{label}] row #{i} mismatch (ordered=#{ordered}):\nSQL: #{sql}\nExpected: #{exp_cmp[i].inspect}\nActual:   #{act_cmp[i].inspect}"
    end
  end
end

# ---------------------------------------------------------------------------
# Dataset Builders (Partitioned across 3 workers + full union for Oracle)
# ---------------------------------------------------------------------------

struct OrderRow
  getter order_id : Int64
  getter customer_id : Int64
  getter region : String
  getter status : String?
  getter amount : Float64?
  getter qty : Int64
  getter ts : Int64

  def initialize(@order_id, @customer_id, @region, @status, @amount, @qty, @ts)
  end
end

struct CustomerRow
  getter customer_id : Int64
  getter name : String
  getter segment : String?
  getter country : String

  def initialize(@customer_id, @name, @segment, @country)
  end
end

struct EventRow
  getter event_id : Int64
  getter order_id : Int64
  getter kind : String
  getter latency_ms : Float64?
  getter ts : Int64

  def initialize(@event_id, @order_id, @kind, @latency_ms, @ts)
  end
end

struct ResourceRow
  getter region : String
  getter tier : String
  getter tax_rate : Float64

  def initialize(@region, @tier, @tax_rate)
  end
end

def build_orders_batch(schema : Columnar::Schema, rows : Array(OrderRow), pool : Columnar::MemoryPool) : Columnar::RecordBatch
  Columnar::RecordBatch.new(schema, [
    Columnar::Int64Array.from_values(rows.map(&.order_id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.customer_id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.region), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_nullable(rows.map(&.status), pool: pool).as(Columnar::ColumnArray),
    Columnar::Float64Array.from_nullable(rows.map(&.amount), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.qty), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.ts), pool: pool, data_type: Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond)).as(Columnar::ColumnArray),
  ])
end

def build_customers_batch(schema : Columnar::Schema, rows : Array(CustomerRow), pool : Columnar::MemoryPool) : Columnar::RecordBatch
  Columnar::RecordBatch.new(schema, [
    Columnar::Int64Array.from_values(rows.map(&.customer_id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.name), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_nullable(rows.map(&.segment), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.country), pool: pool).as(Columnar::ColumnArray),
  ])
end

def build_events_batch(schema : Columnar::Schema, rows : Array(EventRow), pool : Columnar::MemoryPool) : Columnar::RecordBatch
  Columnar::RecordBatch.new(schema, [
    Columnar::Int64Array.from_values(rows.map(&.event_id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.order_id), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.kind), pool: pool).as(Columnar::ColumnArray),
    Columnar::Float64Array.from_nullable(rows.map(&.latency_ms), pool: pool).as(Columnar::ColumnArray),
    Columnar::Int64Array.from_values(rows.map(&.ts), pool: pool, data_type: Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond)).as(Columnar::ColumnArray),
  ])
end

def build_resources_batch(schema : Columnar::Schema, rows : Array(ResourceRow), pool : Columnar::MemoryPool) : Columnar::RecordBatch
  Columnar::RecordBatch.new(schema, [
    Columnar::Utf8ViewArray.from_values(rows.map(&.region), pool: pool).as(Columnar::ColumnArray),
    Columnar::Utf8ViewArray.from_values(rows.map(&.tier), pool: pool).as(Columnar::ColumnArray),
    Columnar::Float64Array.from_values(rows.map(&.tax_rate), pool: pool).as(Columnar::ColumnArray),
  ])
end

# ---------------------------------------------------------------------------
# Main Differential Oracle & Fault-Injection Validation
# ---------------------------------------------------------------------------

puts "=== querious-distributed 3-Worker Differential SQL Oracle & Fault Validation ==="

# Dedicated MemoryPools per node so we verify ZERO memory leaks everywhere!
w_pools = Array(Columnar::MemoryPool).new(3) { Columnar::MemoryPool.new }
coord_pool = Columnar::MemoryPool.new
oracle_pool = Columnar::MemoryPool.new

ctx = Fiber::ExecutionContext::Parallel.new("dist-interop", maximum: 4)

orders_schema = Columnar::Schema.new([
  Columnar::Field.new("order_id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("customer_id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("region", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("status", Columnar::DataType.utf8_view, nullable: true),
  Columnar::Field.new("amount", Columnar::DataType.float64, nullable: true),
  Columnar::Field.new("qty", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("ts", Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond), nullable: false),
])

customers_schema = Columnar::Schema.new([
  Columnar::Field.new("customer_id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("name", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("segment", Columnar::DataType.utf8_view, nullable: true),
  Columnar::Field.new("country", Columnar::DataType.utf8_view, nullable: false),
])

events_schema = Columnar::Schema.new([
  Columnar::Field.new("event_id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("order_id", Columnar::DataType.int64, nullable: false),
  Columnar::Field.new("kind", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("latency_ms", Columnar::DataType.float64, nullable: true),
  Columnar::Field.new("ts", Columnar::DataType.timestamp(Columnar::TimeUnit::Millisecond), nullable: false),
])

resources_schema = Columnar::Schema.new([
  Columnar::Field.new("region", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("tier", Columnar::DataType.utf8_view, nullable: false),
  Columnar::Field.new("tax_rate", Columnar::DataType.float64, nullable: false),
])

# Deterministic rich dataset with NULLs, floats, ints, timestamps, cross-worker join keys
rng = Random.new(424242_u64)
regions = ["east", "west", "north", "south"]
statuses = ["paid", "pending", "cancelled", "shipped", nil]
segments = ["enterprise", "smb", "consumer", nil]
countries = ["US", "CA", "DE", "JP"]
event_kinds = ["created", "charged", "packed", "delivered", "refunded"]

all_customers = (1_i64..18_i64).map do |cid|
  CustomerRow.new(
    customer_id: cid,
    name: "cust_#{sprintf("%02d", cid)}_#{countries[cid % countries.size]}",
    segment: segments[cid % segments.size],
    country: countries[cid % countries.size],
  )
end

# Orders include customer_ids 1..20 (19 & 20 are unmatched for LEFT JOIN testing!)
base_ts = 1_700_000_000_000_i64
all_orders = (1_i64..60_i64).map do |oid|
  cid = ((oid - 1) % 20) + 1
  reg = regions[rng.rand(regions.size)]
  st = statuses[rng.rand(statuses.size)]
  amt = (oid % 7 == 0) ? nil : ((rng.rand(500) + 10).to_f64 + rng.rand(100).to_f64 / 100.0)
  qty = (rng.rand(10) + 1).to_i64
  ts = base_ts + oid * 60_000_i64
  OrderRow.new(oid, cid, reg, st, amt, qty, ts)
end

all_events = (1_i64..90_i64).map do |eid|
  oid = ((eid * 7) % 60) + 1
  kind = event_kinds[eid % event_kinds.size]
  lat = (eid % 9 == 0) ? nil : (rng.rand(200).to_f64 + 0.25 * (eid % 4))
  ts = base_ts + eid * 30_000_i64
  EventRow.new(eid, oid, kind, lat, ts)
end

all_resources = [
  ResourceRow.new("east", "T1", 0.08),
  ResourceRow.new("west", "T2", 0.09),
  ResourceRow.new("north", "T1", 0.05),
  ResourceRow.new("south", "T3", 0.07),
]

# Partition disjointly across 3 workers (using skewed/interleaved moduli so joins MUST cross workers!)
worker_orders = Array(Array(OrderRow)).new(3) { [] of OrderRow }
all_orders.each_with_index { |r, i| worker_orders[i % 3] << r }

worker_customers = Array(Array(CustomerRow)).new(3) { [] of CustomerRow }
all_customers.each_with_index { |r, i| worker_customers[(i + 1) % 3] << r }

worker_events = Array(Array(EventRow)).new(3) { [] of EventRow }
all_events.each_with_index { |r, i| worker_events[(i + 2) % 3] << r }

worker_resources = Array(Array(ResourceRow)).new(3) { [] of ResourceRow }
all_resources.each_with_index { |r, i| worker_resources[i % 3] << r }

# Spin up 3 live FlightWorkerNodes + 1 Single-Node Oracle Session
worker_sessions = [] of Session
worker_tables = [] of MemoryTable
workers = [] of Distributed::FlightWorkerNode
oracle_tables = [] of MemoryTable

oracle_session = Session.new(RuntimeEnv.new(memory_pool: oracle_pool, execution_context: ctx))

begin
  # Register full union dataset in single-node oracle
  oracle_tables << oracle_session.register_batches("orders", orders_schema, [build_orders_batch(orders_schema, all_orders, oracle_pool)])
  oracle_tables << oracle_session.register_batches("customers", customers_schema, [build_customers_batch(customers_schema, all_customers, oracle_pool)])
  oracle_tables << oracle_session.register_batches("events", events_schema, [build_events_batch(events_schema, all_events, oracle_pool)])
  oracle_tables << oracle_session.register_batches("resources", resources_schema, [build_resources_batch(resources_schema, all_resources, oracle_pool)])

  # Start 3 workers on ephemeral ports (port: 0)
  3.times do |i|
    pool = w_pools[i]
    sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
    worker_sessions << sess

    # Split each worker's partition into 2 batches to exercise multi-batch streaming too
    o_mid = worker_orders[i].size // 2
    o_batches = [
      build_orders_batch(orders_schema, worker_orders[i][0...o_mid], pool),
      build_orders_batch(orders_schema, worker_orders[i][o_mid..], pool),
    ]
    worker_tables << sess.register_batches("orders", orders_schema, o_batches)
    worker_tables << sess.register_batches("customers", customers_schema, [build_customers_batch(customers_schema, worker_customers[i], pool)])
    worker_tables << sess.register_batches("events", events_schema, [build_events_batch(events_schema, worker_events[i], pool)])
    worker_tables << sess.register_batches("resources", resources_schema, [build_resources_batch(resources_schema, worker_resources[i], pool)])

    node = Distributed::FlightWorkerNode.new("worker-#{i + 1}", sess, host: "127.0.0.1", port: 0, exec_ctx: ctx)
    node.start
    workers << node
  end

  endpoints = workers.map(&.endpoint)
  coord = Distributed::DistributedCoordinator.new(
    endpoints,
    execution_context: ctx,
    leg_timeout: 5.seconds,
  )

  begin
    puts "[1/3] Started 3 Flight workers on ephemeral ports: #{endpoints.map(&.to_s).join(", ")}"
    health = coord.health_check
    assert_true(health.size == 3 && health.values.all?, "Not all 3 workers healthy: #{health.inspect}")

    # -----------------------------------------------------------------------
    # 35 Diverse Differential SQL Queries (Distributed vs Single-Node Oracle)
    # -----------------------------------------------------------------------
    # Tuple: {label, sql, ordered?, use_hash_shuffle?}
    queries = [
      # --- Category A: Projections, filters, predicates, NULLs, IN, LIKE, CASE, arithmetic (10) ---
      {"proj-basic", "SELECT order_id, region, qty FROM orders", false, false},
      {"filter-compound", "SELECT order_id, region, amount FROM orders WHERE region = 'east' AND qty >= 4 AND amount > 100.0", false, false},
      {"filter-or-in", "SELECT order_id, region, status FROM orders WHERE region IN ('north', 'south') AND (qty <= 3 OR amount >= 300.0)", false, false},
      {"filter-is-null", "SELECT order_id, region, amount, status FROM orders WHERE amount IS NULL OR status IS NULL", false, false},
      {"filter-is-not-null", "SELECT order_id, amount, status FROM orders WHERE amount IS NOT NULL AND status IS NOT NULL", false, false},
      {"filter-like", "SELECT customer_id, name, country FROM customers WHERE name LIKE 'cust_0%' OR name LIKE '%_JP'", false, false},
      {"expr-case-when", "SELECT order_id, CASE WHEN amount IS NULL THEN 'missing' WHEN amount >= 250.0 THEN 'high' WHEN amount >= 100.0 THEN 'mid' ELSE 'low' END AS bucket FROM orders", false, false},
      {"expr-arithmetic", "SELECT order_id, amount * qty AS gross, (qty + 10) * 2 AS scaled_qty FROM orders WHERE amount IS NOT NULL", false, false},
      {"expr-coalesce", "SELECT order_id, COALESCE(status, 'unknown') AS st, COALESCE(amount, 0.0) AS safe_amt FROM orders", false, false},
      {"filter-timestamp-range", "SELECT event_id, order_id, kind FROM events WHERE ts >= #{base_ts + 600_000_i64} AND ts < #{base_ts + 1_800_000_i64} AND latency_ms IS NOT NULL", false, false},

      # --- Category B: Two-phase aggregates (8) ---
      {"agg-global", "SELECT COUNT(*) AS total_rows, COUNT(amount) AS non_null_amt, SUM(amount) AS sum_amt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders", false, false},
      {"agg-group-region", "SELECT region, COUNT(*) AS cnt, SUM(amount) AS sum_amt, AVG(amount) AS avg_amt, MIN(qty) AS min_q, MAX(qty) AS max_q FROM orders GROUP BY region", false, false},
      {"agg-group-having", "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM orders WHERE amount IS NOT NULL GROUP BY region HAVING SUM(amount) > 2000.0 ORDER BY total DESC", true, false},
      {"agg-multi-group", "SELECT region, status, COUNT(*) AS cnt, SUM(qty) AS total_qty, AVG(amount) AS avg_amt FROM orders GROUP BY region, status", false, false},
      {"agg-multi-group-shuffle", "SELECT region, status, COUNT(*) AS cnt, SUM(amount) AS sum_amt FROM orders GROUP BY region, status", false, true},
      {"agg-stats-var-stddev", "SELECT region, VAR_POP(amount) AS vp, STDDEV_POP(amount) AS sp FROM orders WHERE amount IS NOT NULL GROUP BY region ORDER BY region ASC", true, false},
      {"agg-events-by-kind", "SELECT kind, COUNT(*) AS cnt, COUNT(latency_ms) AS valid_lat, MIN(latency_ms) AS mn, MAX(latency_ms) AS mx, AVG(latency_ms) AS av FROM events GROUP BY kind ORDER BY kind ASC", true, false},
      {"agg-null-group-key", "SELECT segment, COUNT(*) AS cnt FROM customers GROUP BY segment", false, false},

      # --- Category C: Joins (INNER, LEFT, RIGHT, Broadcast, Filtered, Join+Agg, 3-way) (7) ---
      {"join-broadcast-inner", "SELECT orders.order_id, orders.region, resources.tier, resources.tax_rate FROM orders INNER JOIN resources ON orders.region = resources.region ORDER BY orders.order_id ASC", true, false},
      {"join-partitioned-inner", "SELECT orders.order_id, customers.name, orders.amount FROM orders INNER JOIN customers ON orders.customer_id = customers.customer_id WHERE orders.amount IS NOT NULL ORDER BY orders.order_id ASC", true, false},
      {"join-partitioned-left", "SELECT orders.order_id, orders.customer_id, customers.name FROM orders LEFT JOIN customers ON orders.customer_id = customers.customer_id ORDER BY orders.order_id ASC", true, false},
      {"join-events-orders", "SELECT events.event_id, events.kind, orders.region, orders.qty FROM events INNER JOIN orders ON events.order_id = orders.order_id WHERE events.latency_ms IS NOT NULL ORDER BY events.event_id ASC", true, false},
      {"join-filtered-agg", "SELECT customers.country, COUNT(*) AS order_cnt, SUM(orders.amount) AS total_amt FROM orders INNER JOIN customers ON orders.customer_id = customers.customer_id WHERE orders.amount IS NOT NULL GROUP BY customers.country ORDER BY country ASC", true, false},
      {"join-broadcast-left-agg", "SELECT resources.tier, COUNT(*) AS cnt, SUM(orders.qty) AS total_qty FROM orders LEFT JOIN resources ON orders.region = resources.region GROUP BY resources.tier ORDER BY tier ASC", true, false},
      {"join-3way", "SELECT orders.order_id, customers.country, resources.tier, orders.qty FROM orders INNER JOIN customers ON orders.customer_id = customers.customer_id INNER JOIN resources ON orders.region = resources.region WHERE orders.qty >= 5 ORDER BY orders.order_id ASC", true, false},

      # --- Category D: ORDER BY + LIMIT / OFFSET & GlobalSort (4) ---
      {"topn-desc-limit", "SELECT order_id, region, amount FROM orders WHERE amount IS NOT NULL ORDER BY amount DESC, order_id ASC LIMIT 12", true, false},
      {"topn-limit-offset", "SELECT order_id, region, amount FROM orders WHERE amount IS NOT NULL ORDER BY amount DESC, order_id ASC LIMIT 10 OFFSET 5", true, false},
      {"global-sort-multi", "SELECT order_id, region, qty FROM orders ORDER BY region ASC, qty DESC, order_id ASC", true, false},
      {"topn-events-latency", "SELECT event_id, kind, latency_ms FROM events WHERE latency_ms IS NOT NULL ORDER BY latency_ms ASC, event_id ASC LIMIT 15 OFFSET 3", true, false},

      # --- Category E: Window functions (3) ---
      {"win-row-number-part", "SELECT order_id, region, qty, ROW_NUMBER() OVER (PARTITION BY region ORDER BY qty DESC, order_id ASC) AS rn FROM orders ORDER BY region ASC, rn ASC", true, true},
      {"win-rank-part", "SELECT customer_id, country, RANK() OVER (PARTITION BY country ORDER BY customer_id ASC) AS rnk FROM customers ORDER BY country ASC, customer_id ASC", true, false},
      {"win-running-sum-global", "SELECT order_id, qty, SUM(qty) OVER (ORDER BY order_id ASC) AS running_qty FROM orders ORDER BY order_id ASC", true, false},

      # --- Category F: DISTINCT, UNION ALL, UNION, INTERSECT, EXCEPT, CTEs (5) ---
      {"distinct-multi-col", "SELECT DISTINCT region, status FROM orders", false, false},
      {"setop-union-all", "SELECT region FROM orders WHERE qty >= 8 UNION ALL SELECT region FROM resources", false, false},
      {"setop-union-distinct", "SELECT region FROM orders WHERE qty >= 8 UNION SELECT region FROM resources ORDER BY region ASC", true, false},
      {"setop-except", "SELECT customer_id FROM orders EXCEPT SELECT customer_id FROM customers ORDER BY customer_id ASC", true, false},
      {"cte-agg-join", "WITH regional AS (SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM orders WHERE amount IS NOT NULL GROUP BY region) SELECT regional.region, regional.cnt, regional.total, resources.tier FROM regional INNER JOIN resources ON regional.region = resources.region ORDER BY regional.region ASC", true, false},
    ]

    puts "[2/3] Executing #{queries.size} differential SQL queries (3-worker distributed vs single-node oracle)..."
    stage_kinds = Hash(String, Int32).new(0)

    queries.each_with_index do |(label, sql, ordered, use_shuffle), idx|
      # 1. Single-node ground-truth oracle
      oracle_batches = oracle_session.collect(oracle_session.sql(sql))
      oracle_rows = begin
        extract_rows(oracle_batches)
      ensure
        oracle_batches.each(&.release)
      end

      # 2. 3-worker distributed execution
      dist_res = coord.execute_distributed_query(sql, pool: coord_pool, use_hash_shuffle: use_shuffle)
      dist_rows = begin
        assert_true(dist_res.warnings.empty?, "Unexpected warnings on [#{label}]: #{dist_res.warnings.inspect}")
        stage_kinds[dist_res.plan.stage_kind.to_s] += 1
        extract_rows(dist_res.batches)
      ensure
        dist_res.release
      end

      compare_results!(label, sql, oracle_rows, dist_rows, ordered)
      puts "      [#{sprintf("%2d", idx + 1)}/#{queries.size}] OK #{label} (#{dist_res.plan.stage_kind}, rows=#{dist_rows.size})" if (idx + 1) % 7 == 0 || idx == queries.size - 1
    end

    # Also verify GlobalLimit exact row count without ORDER BY
    glim_res = coord.execute_distributed_query("SELECT order_id, region FROM orders LIMIT 7", pool: coord_pool)
    begin
      assert_true(glim_res.plan.stage_kind == Distributed::DistributedStageKind::GlobalLimit, "Expected GlobalLimit stage kind")
      assert_true(glim_res.row_count == 7_i64, "Expected exactly 7 rows from GlobalLimit, got #{glim_res.row_count}")
    ensure
      glim_res.release
    end

    # Verify every worker cleaned up all intermediate shuffle stages
    workers.each do |w|
      assert_true(w.service.active_stage_count == 0, "Worker #{w.worker_id} leaked #{w.service.active_stage_count} active shuffle stages!")
    end
    puts "      All #{queries.size + 1} differential queries matched 100%! Stage kinds exercised: #{stage_kinds.inspect}"

    # -----------------------------------------------------------------------
    # Phase 3: Mid-query worker failure -> clean error propagation (no hang, no silent corruption)
    # -----------------------------------------------------------------------
    puts "[3/3] Testing worker failure propagation (stopping worker-3 mid-cluster)..."
    workers[2].stop

    # 3a. Strict mode (default allow_partial_results: false): MUST raise cleanly without hanging!
    strict_raised = false
    fail_start = Time.instant
    begin
      bad_res = coord.execute_distributed_query(
        "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM orders GROUP BY region",
        pool: coord_pool,
        allow_partial_results: false,
      )
      bad_res.release
    rescue ex
      strict_raised = true
      puts "      Strict failure cleanly propagated in #{(Time.instant - fail_start).total_milliseconds.round(1)}ms: #{ex.class} (#{ex.message})"
    end
    fail_elapsed = Time.instant - fail_start
    assert_true(strict_raised, "Expected strict distributed query to raise when worker-3 is stopped (must not silently return corrupted partial result!)")
    assert_true(fail_elapsed < 4.seconds, "Worker failure took too long (#{fail_elapsed}), possible hang!")

    # 3b. Partial-results mode (allow_partial_results: true): MUST return explicit DistributedWarning
    #     naming the failed leg rather than silently succeeding without warnings!
    part_res = coord.execute_distributed_query(
      "SELECT region, COUNT(*) AS cnt FROM orders GROUP BY region",
      pool: coord_pool,
      allow_partial_results: true,
    )
    begin
      assert_true(part_res.partial?, "Expected allow_partial_results query to flag partial? == true when worker-3 is down!")
      assert_true(part_res.warnings.any? { |w| w.worker_id == "worker-3" }, "Expected warning for worker-3, got #{part_res.warnings.inspect}")
      puts "      Partial-results mode returned explicit warning: #{part_res.warnings.map(&.code).inspect} for worker-3 (rows from healthy workers=#{part_res.row_count})."
    ensure
      part_res.release
    end

    # Surviving workers must still have 0 leaked shuffle stages
    workers[0..1].each do |w|
      assert_true(w.service.active_stage_count == 0, "Surviving worker #{w.worker_id} leaked shuffle stages after failure!")
    end
  ensure
    coord.close
  end
ensure
  workers.each { |w| w.stop rescue nil }
  worker_tables.each(&.release)
  oracle_tables.each(&.release)
end

# Give any detached cleanup fibers a brief beat to release buffers
Fiber.yield

# ---------------------------------------------------------------------------
# Strict Zero-Leak MemoryPool Verification Across ALL 5 Pools
# ---------------------------------------------------------------------------
w_pools.each_with_index do |p, idx|
  assert_true(p.used_bytes == 0_i64, "Memory leak in worker-#{idx + 1} pool: #{p.used_bytes} bytes still allocated!")
end
assert_true(coord_pool.used_bytes == 0_i64, "Memory leak in coordinator pool: #{coord_pool.used_bytes} bytes still allocated!")
assert_true(oracle_pool.used_bytes == 0_i64, "Memory leak in oracle pool: #{oracle_pool.used_bytes} bytes still allocated!")

puts "=== PASS: querious-distributed (38 differential queries, worker failure verified, 0 MemoryPool leaks across all 5 pools) ==="
