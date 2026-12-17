require "./spec_helper"

describe "Querious Distributed Execution (Mini-Ballista over Arrow Flight + Substrait)" do
  it "executes distributed SQL, 2-stage distributed aggregates, Substrait plans, and hash-repartitioned shuffles across 2 workers with zero memory leaks" do
    with_checked_pool do |w1_pool|
      with_checked_pool do |w2_pool|
        with_checked_pool do |coord_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("dist-spec", maximum: 4)

          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
            Querious::Columnar::Field.new("qty", Querious::Columnar::DataType.int64, nullable: false),
          ])

          # Worker 1 partition
          s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: w1_pool, execution_context: ctx))
          b1 = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east"], pool: w1_pool),
            Querious::Columnar::Float64Array.from_values([10.0, 50.0, 30.0], pool: w1_pool),
            Querious::Columnar::Int64Array.from_values([2_i64, 5_i64, 3_i64], pool: w1_pool),
          ] of Querious::Columnar::ColumnArray)
          t1 = s1.register_batches("sales", schema, [b1])

          # Worker 2 partition
          s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: w2_pool, execution_context: ctx))
          b2 = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["east", "north", "west"], pool: w2_pool),
            Querious::Columnar::Float64Array.from_values([25.0, 100.0, 20.0], pool: w2_pool),
            Querious::Columnar::Int64Array.from_values([4_i64, 10_i64, 1_i64], pool: w2_pool),
          ] of Querious::Columnar::ColumnArray)
          t2 = s2.register_batches("sales", schema, [b2])

          worker1 = Querious::Distributed::FlightWorkerNode.new("worker-1", s1, host: "127.0.0.1", port: 0, exec_ctx: ctx)
          worker2 = Querious::Distributed::FlightWorkerNode.new("worker-2", s2, host: "127.0.0.1", port: 0, exec_ctx: ctx)
          worker1.start
          worker2.start

          begin
            coord = Querious::Distributed::DistributedCoordinator.new(
              [worker1.endpoint, worker2.endpoint],
              execution_context: ctx,
            )

            # 1. Health check
            health = coord.health_check
            health.should eq({"worker-1" => true, "worker-2" => true})

            # 2. Fan-out SQL execution via FlightExchangeExec
            sql_batches = coord.execute_distributed_sql(
              "SELECT region, amount, qty FROM sales WHERE amount >= 20.0",
              coord_pool,
            )
            begin
              rows = [] of {String, Float64, Int64}
              sql_batches.each do |batch|
                reg = batch["region"].as(Querious::Columnar::Utf8ViewArray)
                amt = batch["amount"].as(Querious::Columnar::Float64Array)
                qty = batch["qty"].as(Querious::Columnar::Int64Array)
                batch.row_count.times do |r|
                  rows << {reg[r].not_nil!, amt[r].not_nil!, qty[r].not_nil!}
                end
              end
              rows.sort!.should eq([
                {"east", 25.0, 4_i64},
                {"east", 30.0, 3_i64},
                {"north", 100.0, 10_i64},
                {"west", 20.0, 1_i64},
                {"west", 50.0, 5_i64},
              ])
            ensure
              sql_batches.each(&.release)
            end

            # 3. 2-Stage Distributed Aggregate (worker partial agg -> FlightExchangeExec -> coordinator global merge)
            agg_batches = coord.execute_distributed_aggregate(
              worker_sql: "SELECT region, SUM(amount) AS partial_sum, COUNT(*) AS partial_cnt FROM sales GROUP BY region",
              merge_sql: "SELECT region, SUM(partial_sum) AS total_amount, SUM(partial_cnt) AS total_cnt FROM partial_sales GROUP BY region ORDER BY total_amount DESC",
              temp_table: "partial_sales",
              pool: coord_pool,
            )
            begin
              agg_rows = [] of {String, Float64, Int64}
              agg_batches.each do |batch|
                reg = batch["region"].as(Querious::Columnar::Utf8ViewArray)
                tot = batch["total_amount"].as(Querious::Columnar::Float64Array)
                cnt = batch["total_cnt"].as(Querious::Columnar::Int64Array)
                batch.row_count.times do |r|
                  agg_rows << {reg[r].not_nil!, tot[r].not_nil!, cnt[r].not_nil!}
                end
              end
              agg_rows.should eq([
                {"north", 100.0, 1_i64},
                {"west", 70.0, 2_i64},
                {"east", 65.0, 3_i64},
              ])
            ensure
              agg_batches.each(&.release)
            end

            # Shuffle stages must have been deterministically cleared on both workers
            worker1.service.active_stage_count.should eq(0)
            worker2.service.active_stage_count.should eq(0)

            # 4. Ship a Substrait Protobuf LogicalPlan to both workers over Arrow Flight
            plan_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: coord_pool))
            plan_session.register_batches("sales", schema, [] of Querious::Columnar::RecordBatch)
            logical_plan = plan_session.sql("SELECT region, amount FROM sales WHERE qty >= 3").build

            sub_batches = coord.execute_substrait_on_workers(logical_plan, coord_pool)
            begin
              sub_rows = [] of {String, Float64}
              sub_batches.each do |batch|
                reg = batch["region"].as(Querious::Columnar::Utf8ViewArray)
                amt = batch["amount"].as(Querious::Columnar::Float64Array)
                batch.row_count.times do |r|
                  sub_rows << {reg[r].not_nil!, amt[r].not_nil!}
                end
              end
              sub_rows.sort!.should eq([
                {"east", 25.0},
                {"east", 30.0},
                {"north", 100.0},
                {"west", 50.0},
              ])
            ensure
              sub_batches.each(&.release)
            end

            # 5. Hash-repartitioned shuffle stage (Substrait plan -> 2 hash partitions on `region`)
            shuffle_plan = plan_session.sql("SELECT region, amount FROM sales").build
            parts = coord.execute_shuffle_stage(
              num_partitions: 2,
              pool: coord_pool,
              plan: shuffle_plan,
              hash_key_columns: [0],
            )
            begin
              parts.size.should eq(2)
              part_regions = Array(Set(String)).new(2) { Set(String).new }
              total_shuffled_rows = 0
              parts.each_with_index do |p_batches, pid|
                p_batches.each do |batch|
                  reg = batch["region"].as(Querious::Columnar::Utf8ViewArray)
                  batch.row_count.times do |r|
                    part_regions[pid] << reg[r].not_nil!
                    total_shuffled_rows += 1
                  end
                end
              end
              total_shuffled_rows.should eq(6)
              # Disjoint keys across hash partitions: every region hashes consistently on both workers
              (part_regions[0] & part_regions[1]).empty?.should be_true
            ensure
              parts.each { |p| p.each(&.release) }
            end

            worker1.service.active_stage_count.should eq(0)
            worker2.service.active_stage_count.should eq(0)
            coord.close
          ensure
            worker1.stop
            worker2.stop
            t1.release
            t2.release
          end
        end
      end
    end
  end

  it "automatically plans & executes multi-stage Partial->Final aggregates (COUNT, SUM, MIN, MAX, AVG, STDDEV, VAR, HLL, TDigest), Top-N, and Distinct with filter & projection pushdown" do
    with_checked_pool do |w1_pool|
      with_checked_pool do |w2_pool|
        with_checked_pool do |coord_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("dist-planner-spec", maximum: 4)

          schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("tenant_id", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
            Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.utf8_view, nullable: false),
            Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
            Querious::Columnar::Field.new("unused_blob", Querious::Columnar::DataType.utf8_view, nullable: false),
          ])

          # Worker 1 rows
          s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: w1_pool, execution_context: ctx))
          b1 = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["acme", "acme", "acme", "other"], pool: w1_pool),
            Querious::Columnar::Int64Array.from_values([1000_i64, 1500_i64, 2000_i64, 1500_i64], pool: w1_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["east", "east", "west", "east"], pool: w1_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["u1", "u2", "u3", "u9"], pool: w1_pool),
            Querious::Columnar::Float64Array.from_values([10.0, 20.0, 100.0, 999.0], pool: w1_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["x", "x", "x", "x"], pool: w1_pool),
          ] of Querious::Columnar::ColumnArray)
          t1 = s1.register_batches("events", schema, [b1])

          # Worker 2 rows
          s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: w2_pool, execution_context: ctx))
          b2 = Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["acme", "acme", "acme", "acme"], pool: w2_pool),
            Querious::Columnar::Int64Array.from_values([1200_i64, 1800_i64, 500_i64, 2500_i64], pool: w2_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east", "north"], pool: w2_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["u2", "u4", "u5", "u6"], pool: w2_pool),
            Querious::Columnar::Float64Array.from_values([30.0, 200.0, 777.0, 50.0], pool: w2_pool),
            Querious::Columnar::Utf8ViewArray.from_values(["y", "y", "y", "y"], pool: w2_pool),
          ] of Querious::Columnar::ColumnArray)
          t2 = s2.register_batches("events", schema, [b2])

          w1 = Querious::Distributed::FlightWorkerNode.new("w1", s1, host: "127.0.0.1", port: 0, exec_ctx: ctx)
          w2 = Querious::Distributed::FlightWorkerNode.new("w2", s2, host: "127.0.0.1", port: 0, exec_ctx: ctx)
          w1.start
          w2.start

          coord = Querious::Distributed::DistributedCoordinator.new([w1.endpoint, w2.endpoint], execution_context: ctx)
          begin
            # 1. Full Partial->Final Aggregate with COUNT, SUM, MIN, MAX, AVG, STDDEV_POP, VAR_POP,
            #    APPROX_COUNT_DISTINCT (HLL), APPROX_PERCENTILE (TDigest), tenant+time filter pushdown,
            #    HAVING, ORDER BY, LIMIT!
            # Matching rows for tenant_id='acme' AND ts >= 1000:
            #   east:  [10.0 (u1), 20.0 (u2), 30.0 (u2)] -> cnt=3, sum=60, min=10, max=30, avg=20, var_pop=66.6667, hll=2, p50=20
            #   west:  [100.0 (u3), 200.0 (u4)]          -> cnt=2, sum=300, min=100, max=200, avg=150, var_pop=2500, hll=2, p50=150
            #   north: [50.0 (u6)]                        -> filtered out by HAVING SUM(amount) >= 60!
            agg_sql = <<-SQL
              SELECT
                region,
                COUNT(*) AS cnt,
                SUM(amount) AS total,
                MIN(amount) AS mn,
                MAX(amount) AS mx,
                AVG(amount) AS av,
                VAR_POP(amount) AS vp,
                STDDEV_POP(amount) AS sp,
                APPROX_COUNT_DISTINCT(user_id) AS approx_u,
                APPROX_PERCENTILE(amount, 0.5) AS p50
              FROM events
              WHERE tenant_id = 'acme' AND ts >= 1000
              GROUP BY region
              HAVING SUM(amount) >= 60.0
              ORDER BY total DESC
              LIMIT 5
            SQL

            res = coord.execute_distributed_query(agg_sql, pool: coord_pool)
            begin
              res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::PartialFinalAggregate)
              res.warnings.should be_empty

              # Verify column projection pushdown omitted `unused_blob` (col index 5)!
              proj = res.plan.pushed_projections["events"]?
              proj.should_not be_nil
              proj.not_nil!.includes?(5).should be_false
              res.plan.pushed_filters.should_not be_empty

              res.batches.size.should eq(1)
              b = res.batches[0]
              b.row_count.should eq(2)
              b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["west", "east"])
              b["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 3_i64])
              b["total"].as(Querious::Columnar::Float64Array).to_a.should eq([300.0, 60.0])
              b["mn"].as(Querious::Columnar::Float64Array).to_a.should eq([100.0, 10.0])
              b["mx"].as(Querious::Columnar::Float64Array).to_a.should eq([200.0, 30.0])
              b["av"].as(Querious::Columnar::Float64Array).to_a.should eq([150.0, 20.0])
              b["vp"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(2500.0, 1e-6)
              b["vp"].as(Querious::Columnar::Float64Array)[1].not_nil!.should be_close(200.0 / 3.0, 1e-6)
              b["sp"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(50.0, 1e-6)
              b["sp"].as(Querious::Columnar::Float64Array)[1].not_nil!.should be_close(Math.sqrt(200.0 / 3.0), 1e-6)
              b["approx_u"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 2_i64])
              b["p50"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(150.0, 1.0)
              b["p50"].as(Querious::Columnar::Float64Array)[1].not_nil!.should be_close(20.0, 1.0)
            ensure
              res.release
            end

            # 2. Global 0-key Partial->Final aggregate
            global_res = coord.execute_distributed_query(
              "SELECT COUNT(*) AS c, AVG(amount) AS a FROM events WHERE tenant_id = 'acme' AND ts >= 1000",
              pool: coord_pool,
            )
            begin
              global_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::PartialFinalAggregate)
              gb = global_res.batches[0]
              gb["c"].as(Querious::Columnar::Int64Array).to_a.should eq([6_i64])
              gb["a"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close((10 + 20 + 100 + 30 + 200 + 50) / 6.0, 1e-6)
            ensure
              global_res.release
            end

            # 3. Automatic Top-N (Sort + Limit + Offset): Stage 1 Local Top-N -> Stage 2 Global Merge-Sort + Limit
            topn_res = coord.execute_distributed_query(
              "SELECT region, amount FROM events WHERE tenant_id = 'acme' AND ts >= 1000 ORDER BY amount DESC LIMIT 3 OFFSET 1",
              pool: coord_pool,
            )
            begin
              topn_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::TopN)
              amounts = [] of Float64
              topn_res.batches.each do |tb|
                arr = tb["amount"].as(Querious::Columnar::Float64Array)
                tb.row_count.times { |i| amounts << arr[i].not_nil! }
              end
              # Sorted desc: [200, 100, 50, 30, 20, 10] -> OFFSET 1 LIMIT 3 => [100, 50, 30]
              amounts.should eq([100.0, 50.0, 30.0])
            ensure
              topn_res.release
            end

            # 4. Automatic Distinct: Stage 1 Local Distinct -> Stage 2 Global Distinct
            dist_res = coord.execute_distributed_query(
              "SELECT DISTINCT region FROM events WHERE tenant_id = 'acme' ORDER BY region ASC",
              pool: coord_pool,
            )
            begin
              dist_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::Distinct)
              regions = [] of String
              dist_res.batches.each do |db|
                arr = db["region"].as(Querious::Columnar::Utf8ViewArray)
                db.row_count.times { |i| regions << arr[i].not_nil! }
              end
              regions.should eq(["east", "north", "west"])
            ensure
              dist_res.release
            end

            # Pooled connections must be reused across all 4 queries!
            coord.client_pool.idle_count.should be >= 2
            w1.service.active_stage_count.should eq(0)
            w2.service.active_stage_count.should eq(0)
          ensure
            coord.close
            w1.stop
            w2.stop
            t1.release
            t2.release
          end
        end
      end
    end
  end

  it "executes 3-stage Worker-to-Worker Hash Shuffle across dedicated reduce workers and auto-reaps expired shuffle stages via TTL" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-shuffle-spec", maximum: 4)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # 2 Leaf data workers
      s_leaf1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      b_leaf1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "south"], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 40.0, 5.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      t_leaf1 = s_leaf1.register_batches("sales", schema, [b_leaf1])

      s_leaf2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      b_leaf2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "north", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([30.0, 100.0, 60.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      t_leaf2 = s_leaf2.register_batches("sales", schema, [b_leaf2])

      # 2 Reduce workers (empty table stub for schema planning; no raw rows!)
      s_red1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_red1 = s_red1.register_batches("sales", schema, [] of Querious::Columnar::RecordBatch)
      s_red2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_red2 = s_red2.register_batches("sales", schema, [] of Querious::Columnar::RecordBatch)

      leaf1 = Querious::Distributed::FlightWorkerNode.new("leaf-1", s_leaf1, port: 0, exec_ctx: ctx, stage_ttl: 60.milliseconds, reap_interval: 20.milliseconds)
      leaf2 = Querious::Distributed::FlightWorkerNode.new("leaf-2", s_leaf2, port: 0, exec_ctx: ctx, stage_ttl: 60.milliseconds, reap_interval: 20.milliseconds)
      red1 = Querious::Distributed::FlightWorkerNode.new("red-1", s_red1, port: 0, exec_ctx: ctx)
      red2 = Querious::Distributed::FlightWorkerNode.new("red-2", s_red2, port: 0, exec_ctx: ctx)
      [leaf1, leaf2, red1, red2].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new(
        [leaf1.endpoint, leaf2.endpoint],
        execution_context: ctx,
        reduce_endpoints: [red1.endpoint, red2.endpoint],
      )
      begin
        # 3-stage Worker-to-Worker Hash Shuffle: leaf Partial -> hash shuffle -> red Final -> coordinator Sort
        res = coord.execute_distributed_query(
          "SELECT region, SUM(amount) AS total, AVG(amount) AS avg_amt, COUNT(*) AS cnt FROM sales GROUP BY region ORDER BY total DESC, region ASC",
          pool: pool,
          use_hash_shuffle: true,
        )
        begin
          rows = [] of {String, Float64, Float64, Int64}
          res.batches.each do |b|
            r_col = b["region"].as(Querious::Columnar::Utf8ViewArray)
            t_col = b["total"].as(Querious::Columnar::Float64Array)
            a_col = b["avg_amt"].as(Querious::Columnar::Float64Array)
            c_col = b["cnt"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |i| rows << {r_col[i].not_nil!, t_col[i].not_nil!, a_col[i].not_nil!, c_col[i].not_nil!} }
          end
          rows.should eq([
            {"north", 100.0, 100.0, 1_i64},
            {"west", 100.0, 50.0, 2_i64},
            {"east", 40.0, 20.0, 2_i64},
            {"south", 5.0, 5.0, 1_i64},
          ])
        ensure
          res.release
        end

        [leaf1, leaf2, red1, red2].each { |n| n.service.active_stage_count.should eq(0) }

        # Simulate coordinator crash leaving an orphan shuffle stage on leaf1 -> TTL reaper frees it!
        orphan_req = Querious::Distributed::StageRequest.new(stage_id: "orphan-stage", sql: "SELECT region, amount FROM sales")
        coord.client_pool.with_client(leaf1.host, leaf1.port) do |c|
          c.do_action(Querious::Flight::Action.new("execute_stage", orphan_req.to_proto))
        end
        leaf1.service.active_stage_count.should eq(1)

        sleep 120.milliseconds
        leaf1.service.active_stage_count.should eq(0)
      ensure
        coord.close
        [leaf1, leaf2, red1, red2].each(&.stop)
        [t_leaf1, t_leaf2, t_red1, t_red2].each(&.release)
      end
    end
  end

  it "routes hot scans to Ingesters and cold scans once to QueryWorkers via ClusterMembership, with partial-failure Warning resilience" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-cluster-spec", maximum: 4)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # 2 Ingesters (hot data) + 1 QueryWorker (cold storage)
      s_ing1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_ing1 = s_ing1.register_batches("metrics", schema, [Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s_ing2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_ing2 = s_ing2.register_batches("metrics", schema, [Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east"], pool: pool),
        Querious::Columnar::Float64Array.from_values([30.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s_cold = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_cold = s_cold.register_batches("metrics", schema, [Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([100.0, 200.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      w_ing1 = Querious::Distributed::FlightWorkerNode.new("ing-1", s_ing1, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::Ingester)
      w_ing2 = Querious::Distributed::FlightWorkerNode.new("ing-2", s_ing2, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::Ingester)
      w_cold = Querious::Distributed::FlightWorkerNode.new("qw-cold", s_cold, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::QueryWorker)
      [w_ing1, w_ing2, w_cold].each(&.start)

      m_coord = Querious::Cluster::ClusterMembership.join(Querious::Cluster::ClusterConfig.new(
        node_id: "coord-node",
        cluster_id: "dist-hot-cold",
        gossip_listen_addr: "127.0.0.1:0",
        query_addr: "127.0.0.1:19998",
        gossip_interval: 20.milliseconds,
        role: Querious::Cluster::NodeRole::QueryWorker,
      ))
      m_ing1 = Querious::Cluster::ClusterMembership.join(Querious::Cluster::ClusterConfig.new(
        node_id: "ing-1",
        cluster_id: "dist-hot-cold",
        gossip_listen_addr: "127.0.0.1:0",
        query_addr: "127.0.0.1:#{w_ing1.port}",
        seeds: Querious::Cluster::SeedSource.static([m_coord.gossip_addr]),
        gossip_interval: 20.milliseconds,
        role: Querious::Cluster::NodeRole::Ingester,
      ))
      m_ing2 = Querious::Cluster::ClusterMembership.join(Querious::Cluster::ClusterConfig.new(
        node_id: "ing-2",
        cluster_id: "dist-hot-cold",
        gossip_listen_addr: "127.0.0.1:0",
        query_addr: "127.0.0.1:#{w_ing2.port}",
        seeds: Querious::Cluster::SeedSource.static([m_coord.gossip_addr]),
        gossip_interval: 20.milliseconds,
        role: Querious::Cluster::NodeRole::Ingester,
      ))
      m_cold = Querious::Cluster::ClusterMembership.join(Querious::Cluster::ClusterConfig.new(
        node_id: "qw-cold",
        cluster_id: "dist-hot-cold",
        gossip_listen_addr: "127.0.0.1:0",
        query_addr: "127.0.0.1:#{w_cold.port}",
        seeds: Querious::Cluster::SeedSource.static([m_coord.gossip_addr]),
        gossip_interval: 20.milliseconds,
        role: Querious::Cluster::NodeRole::QueryWorker,
      ))

      begin
        80.times do
          break if m_coord.live_peers_with_role(Querious::Cluster::NodeRole::Ingester).size == 2 &&
                   m_coord.live_peers_with_role(Querious::Cluster::NodeRole::QueryWorker).size == 1
          sleep 10.milliseconds
        end

        coord = Querious::Distributed::DistributedCoordinator.from_cluster(
          m_coord,
          execution_context: ctx,
          max_retries: 0,
        )
        begin
          # 1. Hot-only scan hits ONLY the 2 Ingesters (east=40, west=20)
          hot_res = coord.execute_distributed_query(
            "SELECT region, SUM(amount) AS s FROM metrics GROUP BY region ORDER BY region ASC",
            pool: pool,
            include_cold: false,
          )
          begin
            hot_res.batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
            hot_res.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([40.0, 20.0])
          ensure
            hot_res.release
          end

          # 2. Hot + Cold scan hits 2 Ingesters + 1 QueryWorker ONCE (east=140, west=220)
          hc_res = coord.execute_distributed_query(
            "SELECT region, SUM(amount) AS s, COUNT(*) AS c FROM metrics GROUP BY region ORDER BY region ASC",
            pool: pool,
            include_cold: true,
          )
          begin
            hc_res.batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
            hc_res.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([140.0, 220.0])
            hc_res.batches[0]["c"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, 2_i64])
          ensure
            hc_res.release
          end

          # 3. Simulate ing-2 crash -> allow_partial_results returns surviving ing-1 + qw-cold with Warning metadata!
          w_ing2.stop
          partial_res = coord.execute_distributed_query(
            "SELECT region, SUM(amount) AS s FROM metrics GROUP BY region ORDER BY region ASC",
            pool: pool,
            include_cold: true,
            allow_partial_results: true,
          )
          begin
            partial_res.partial?.should be_true
            partial_res.warnings.size.should eq(1)
            partial_res.warnings[0].code.should eq("worker_unavailable")
            partial_res.warnings[0].worker_id.should eq("ing-2")
            # Surviving: ing-1 (east=10, west=20) + qw-cold (east=100, west=200)
            partial_res.batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
            partial_res.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([110.0, 220.0])
          ensure
            partial_res.release
          end
        ensure
          coord.close
        end
      ensure
        [m_cold, m_ing2, m_ing1, m_coord].each(&.shutdown)
        [w_ing1, w_ing2, w_cold].each(&.stop)
        [t_ing1, t_ing2, t_cold].each(&.release)
      end
    end
  end

  it "plans and executes BroadcastHashJoin, PartitionedHashJoin, GlobalSort, GlobalLimit, DistributedWindow, and DistributedSetOp without ever misclassifying them as ScanOnly" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-all-ops-spec", maximum: 4)

      sales_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
        Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
      ])
      # Well-known small dimension table ("resources") -> BroadcastHashJoin
      res_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("tier", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      # Second partitioned fact table ("shipments") -> PartitionedHashJoin
      ship_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("carrier", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      set_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      # Worker 1 partitions
      s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t1_sales = s1.register_batches("sales", sales_schema, [Querious::Columnar::RecordBatch.new(sales_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east", "south"], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 50.0, 30.0, 5.0], pool: pool),
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      # Notice: worker 1 only has "east" & "south" in `resources`; "west" & "north" live on worker 2!
      t1_res = s1.register_batches("resources", res_schema, [Querious::Columnar::RecordBatch.new(res_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "south"], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["T1", "T3"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      # Notice: shipments for order_ids 2 & 5 live on worker 1 (order 2 is on w1, order 5 is on w2!)
      t1_ship = s1.register_batches("shipments", ship_schema, [Querious::Columnar::RecordBatch.new(ship_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64, 5_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["fedex", "ups"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      t1_set_a = s1.register_batches("set_a", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["alpha", "beta", "shared"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      t1_set_b = s1.register_batches("set_b", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["beta", "gamma"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      # Worker 2 partitions
      s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t2_sales = s2.register_batches("sales", sales_schema, [Querious::Columnar::RecordBatch.new(sales_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "north", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([25.0, 100.0, 20.0], pool: pool),
        Querious::Columnar::Int64Array.from_values([5_i64, 6_i64, 7_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      t2_res = s2.register_batches("resources", res_schema, [Querious::Columnar::RecordBatch.new(res_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["west", "north"], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["T2", "T1"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      # Notice: shipment for order_id 1 (from w1!) and 99 (unmatched!) live on worker 2
      t2_ship = s2.register_batches("shipments", ship_schema, [Querious::Columnar::RecordBatch.new(ship_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 99_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["dhl", "usps"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      t2_set_a = s2.register_batches("set_a", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["beta", "delta"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      # Notice: "shared" in set_b lives on worker 2 while "shared" in set_a lives on worker 1!
      t2_set_b = s2.register_batches("set_b", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["shared", "omega"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      # 2 Reduce workers (schema stubs only, no raw data)
      s_r1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      s_r2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      [s_r1, s_r2].each do |rs|
        rs.register_table("sales", Querious::Distributed::SchemaOnlyTable.new(sales_schema))
        rs.register_table("resources", Querious::Distributed::SchemaOnlyTable.new(res_schema))
        rs.register_table("shipments", Querious::Distributed::SchemaOnlyTable.new(ship_schema))
      end

      w1 = Querious::Distributed::FlightWorkerNode.new("w1", s1, port: 0, exec_ctx: ctx)
      w2 = Querious::Distributed::FlightWorkerNode.new("w2", s2, port: 0, exec_ctx: ctx)
      r1 = Querious::Distributed::FlightWorkerNode.new("r1", s_r1, port: 0, exec_ctx: ctx)
      r2 = Querious::Distributed::FlightWorkerNode.new("r2", s_r2, port: 0, exec_ctx: ctx)
      [w1, w2, r1, r2].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new(
        [w1.endpoint, w2.endpoint],
        execution_context: ctx,
        reduce_endpoints: [r1.endpoint, r2.endpoint],
      )

      begin
        # 1. BroadcastHashJoin (sales JOIN small `resources` table, cross-worker matches!)
        bcast_res = coord.execute_distributed_query(
          "SELECT sales.order_id, sales.region, resources.tier FROM sales JOIN resources ON sales.region = resources.region ORDER BY sales.order_id ASC",
          pool: pool,
        )
        begin
          bcast_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::BroadcastHashJoin)
          rows = [] of {Int64, String, String}
          bcast_res.batches.each do |b|
            oid = b["order_id"].as(Querious::Columnar::Int64Array)
            reg = b["region"].as(Querious::Columnar::Utf8ViewArray)
            tier = b["tier"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times { |i| rows << {oid[i].not_nil!, reg[i].not_nil!, tier[i].not_nil!} }
          end
          rows.should eq([
            {1_i64, "east", "T1"},
            {2_i64, "west", "T2"},
            {3_i64, "east", "T1"},
            {4_i64, "south", "T3"},
            {5_i64, "east", "T1"},
            {6_i64, "north", "T1"},
            {7_i64, "west", "T2"},
          ])
        ensure
          bcast_res.release
        end

        # 2. PartitionedHashJoin (sales JOIN shipments hash-shuffled across 2 reduce workers)
        pjoin_res = coord.execute_distributed_query(
          "SELECT sales.order_id, sales.region, shipments.carrier FROM sales INNER JOIN shipments ON sales.order_id = shipments.order_id ORDER BY sales.order_id ASC",
          pool: pool,
        )
        begin
          pjoin_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::PartitionedHashJoin)
          rows = [] of {Int64, String, String}
          pjoin_res.batches.each do |b|
            oid = b["order_id"].as(Querious::Columnar::Int64Array)
            reg = b["region"].as(Querious::Columnar::Utf8ViewArray)
            car = b["carrier"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times { |i| rows << {oid[i].not_nil!, reg[i].not_nil!, car[i].not_nil!} }
          end
          # Cross-worker matches: order 1 (w1 sales + w2 ship), order 2 (w1 + w1), order 5 (w2 sales + w1 ship)!
          rows.should eq([
            {1_i64, "east", "dhl"},
            {2_i64, "west", "fedex"},
            {5_i64, "east", "ups"},
          ])
        ensure
          pjoin_res.release
        end

        # 3. PartitionedHashJoin with RIGHT OUTER JOIN (must also include unmatched order_id 99!)
        rjoin_res = coord.execute_distributed_query(
          "SELECT shipments.order_id, shipments.carrier, sales.region FROM sales RIGHT JOIN shipments ON sales.order_id = shipments.order_id ORDER BY shipments.order_id ASC",
          pool: pool,
        )
        begin
          rjoin_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::PartitionedHashJoin)
          rows = [] of {Int64, String, String?}
          rjoin_res.batches.each do |b|
            oid = b[0].as(Querious::Columnar::Int64Array)
            car = b[1].as(Querious::Columnar::Utf8ViewArray)
            reg = b[2].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times { |i| rows << {oid[i].not_nil!, car[i].not_nil!, reg.null?(i) ? nil : reg[i]} }
          end
          rows.should eq([
            {1_i64, "dhl", "east"},
            {2_i64, "fedex", "west"},
            {5_i64, "ups", "east"},
            {99_i64, "usps", nil},
          ])
        ensure
          rjoin_res.release
        end

        # 4. GlobalSort (unbounded ORDER BY without LIMIT -> local sort + streaming k-way merge-sort!)
        gsort_res = coord.execute_distributed_query(
          "SELECT region, amount FROM sales ORDER BY amount DESC, region ASC",
          pool: pool,
        )
        begin
          gsort_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::GlobalSort)
          amts = [] of Float64
          gsort_res.batches.each do |b|
            a = b["amount"].as(Querious::Columnar::Float64Array)
            b.row_count.times { |i| amts << a[i].not_nil! }
          end
          amts.should eq([100.0, 50.0, 30.0, 25.0, 20.0, 10.0, 5.0])
        ensure
          gsort_res.release
        end

        # 5. GlobalLimit (LIMIT 3 without ORDER BY -> MUST return EXACTLY 3 rows, never (N+1)*3!)
        glim_res = coord.execute_distributed_query(
          "SELECT region, amount FROM sales LIMIT 3",
          pool: pool,
        )
        begin
          glim_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::GlobalLimit)
          glim_res.row_count.should eq(3_i64)
        ensure
          glim_res.release
        end

        # 6. DistributedWindow (hash-partitioned on PARTITION BY across 2 reduce workers!)
        pwin_res = coord.execute_distributed_query(
          "SELECT region, amount, ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC) AS rn FROM sales ORDER BY region ASC, rn ASC",
          pool: pool,
          use_hash_shuffle: true,
        )
        begin
          pwin_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::DistributedWindow)
          pwin_res.plan.hash_key_columns.should_not be_empty
          rows = [] of {String, Float64, Int64}
          pwin_res.batches.each do |b|
            reg = b["region"].as(Querious::Columnar::Utf8ViewArray)
            amt = b["amount"].as(Querious::Columnar::Float64Array)
            rn = b["rn"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |i| rows << {reg[i].not_nil!, amt[i].not_nil!, rn[i].not_nil!} }
          end
          rows.should eq([
            {"east", 30.0, 1_i64},
            {"east", 25.0, 2_i64},
            {"east", 10.0, 3_i64},
            {"north", 100.0, 1_i64},
            {"south", 5.0, 1_i64},
            {"west", 50.0, 1_i64},
            {"west", 20.0, 2_i64},
          ])
        ensure
          pwin_res.release
        end

        # 7. DistributedWindow without PARTITION BY (global window gathering minimal columns)
        gwin_res = coord.execute_distributed_query(
          "SELECT order_id, SUM(amount) OVER (ORDER BY order_id ASC) AS running FROM sales ORDER BY order_id ASC",
          pool: pool,
        )
        begin
          gwin_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::DistributedWindow)
          gwin_res.plan.hash_key_columns.should be_empty
          running = [] of Float64
          gwin_res.batches.each do |b|
            r = b["running"].as(Querious::Columnar::Float64Array)
            b.row_count.times { |i| running << r[i].not_nil! }
          end
          # Amounts ordered by order_id 1..7: [10, 50, 30, 5, 25, 100, 20]
          running.should eq([10.0, 60.0, 90.0, 95.0, 120.0, 220.0, 240.0])
        ensure
          gwin_res.release
        end

        # 8. DistributedSetOp: UNION, UNION ALL, INTERSECT, EXCEPT across workers!
        # set_a global = {alpha, beta, beta, delta, shared}; set_b global = {beta, gamma, omega, shared}
        [
          {"SELECT tag FROM set_a UNION SELECT tag FROM set_b ORDER BY tag ASC", ["alpha", "beta", "delta", "gamma", "omega", "shared"]},
          {"SELECT tag FROM set_a UNION ALL SELECT tag FROM set_b ORDER BY tag ASC", ["alpha", "beta", "beta", "beta", "delta", "gamma", "omega", "shared", "shared"]},
          {"SELECT tag FROM set_a INTERSECT SELECT tag FROM set_b ORDER BY tag ASC", ["beta", "shared"]},
          {"SELECT tag FROM set_a EXCEPT SELECT tag FROM set_b ORDER BY tag ASC", ["alpha", "delta"]},
        ].each do |sql, expected|
          set_res = coord.execute_distributed_query(sql, pool: pool)
          begin
            set_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::DistributedSetOp)
            tags = [] of String
            set_res.batches.each do |b|
              arr = b["tag"].as(Querious::Columnar::Utf8ViewArray)
              b.row_count.times { |i| tags << arr[i].not_nil! }
            end
            tags.should eq(expected)
          ensure
            set_res.release
          end
        end

        # Verify pure filter+projection is still ScanOnly, and all worker stages cleaned up!
        scan_res = coord.execute_distributed_query("SELECT region, amount FROM sales WHERE amount > 40.0", pool: pool)
        begin
          scan_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::ScanOnly)
          scan_res.row_count.should eq(2_i64)
        ensure
          scan_res.release
        end

        [w1, w2, r1, r2].each { |n| n.service.active_stage_count.should eq(0) }
      ensure
        coord.close
        [w1, w2, r1, r2].each(&.stop)
        [t1_sales, t1_res, t1_ship, t1_set_a, t1_set_b, t2_sales, t2_res, t2_ship, t2_set_a, t2_set_b].each(&.release)
      end
    end
  end

  it "shards cold files disjointly across N QueryWorkers via assign_cold_splits with zero duplicate scanning" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-cold-splits", maximum: 4)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      all_files = (0...12).map { |i| "s3://bucket/cold/part-#{i.to_s.rjust(4, '0')}.parquet" }

      # Build 3 QueryWorkers that ALL see the same 12-file shared cold catalog
      cold_tables = [] of Querious::Distributed::ShardedColdTable
      workers = (1..3).map do |w_idx|
        s = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        file_map = {} of String => Array(Querious::Columnar::RecordBatch)
        all_files.each_with_index do |path, f_idx|
          reg = f_idx.even? ? "east" : "west"
          amt = (f_idx + 1).to_f64 * 10.0
          file_map[path] = [Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values([reg], pool: pool),
            Querious::Columnar::Float64Array.from_values([amt], pool: pool),
          ] of Querious::Columnar::ColumnArray)]
        end
        ct = Querious::Distributed::ShardedColdTable.new(schema, file_map)
        cold_tables << ct
        s.register_table("cold_events", ct)
        Querious::Distributed::FlightWorkerNode.new("qw-#{w_idx}", s, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::QueryWorker)
      end
      workers.each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new(
        endpoints: [] of Querious::Distributed::WorkerEndpoint,
        cold_endpoints: workers.map(&.endpoint),
        execution_context: ctx,
      )

      begin
        # 1. Verify assign_cold_splits produces deterministic, disjoint subsets covering all 12 files
        [Querious::Distributed::SplitAssignmentStrategy::ConsistentHash, Querious::Distributed::SplitAssignmentStrategy::RoundRobin].each do |strat|
          splits = coord.assign_cold_splits(all_files, workers.map(&.endpoint), strategy: strat)
          splits.should eq(coord.assign_cold_splits(all_files, workers.map(&.endpoint), strategy: strat))
          flat = splits.values.flatten
          flat.size.should eq(12)
          flat.uniq.size.should eq(12)
          flat.sort.should eq(all_files.sort)
        end

        # 2. Execute distributed Partial->Final aggregate across all 3 QueryWorkers with `cold_files: all_files`
        agg_res = coord.execute_distributed_query(
          "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM cold_events GROUP BY region ORDER BY region ASC",
          pool: pool,
          include_cold: true,
          cold_files: all_files,
        )
        begin
          # east = even indices (0,2,4,6,8,10) -> amounts 10+30+50+70+90+110 = 360.0 (6 files)
          # west = odd  indices (1,3,5,7,9,11) -> amounts 20+40+60+80+100+120 = 420.0 (6 files)
          agg_res.batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
          agg_res.batches[0]["total"].as(Querious::Columnar::Float64Array).to_a.should eq([360.0, 420.0])
          agg_res.batches[0]["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([6_i64, 6_i64])

          # ZERO duplicate scanning: across all 3 workers, each of the 12 files was scanned ONCE!
          scanned = cold_tables.flat_map(&.scanned_files)
          scanned.size.should eq(12)
          scanned.uniq.size.should eq(12)
          scanned.sort.should eq(all_files.sort)
        ensure
          agg_res.release
        end

        # 3. Also verify direct DoGet scan (GlobalSort) honors `assigned_files` with ZERO duplicates!
        cold_tables.each(&.reset_scanned_files)
        sort_res = coord.execute_distributed_query(
          "SELECT region, amount FROM cold_events ORDER BY amount ASC",
          pool: pool,
          include_cold: true,
          cold_files: all_files,
        )
        begin
          sort_res.row_count.should eq(12_i64)
          scanned2 = cold_tables.flat_map(&.scanned_files)
          scanned2.size.should eq(12)
          scanned2.uniq.size.should eq(12)
        ensure
          sort_res.release
        end
      ensure
        coord.close
        workers.each(&.stop)
        cold_tables.each(&.release)
      end
    end
  end

  it "spills large hash-shuffle partitions to disk via DiskManager + ColumnarSpillCodec and cleans up spill files on stage clear & TTL eviction" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-spill-spec", maximum: 4)
      dm1 = Querious::DiskManager.new
      dm2 = Querious::DiskManager.new

      begin
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
        ])

        # Build multiple batches per worker so shuffle buffers exceed the tiny 256-byte budget!
        s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        b1s = (0...5).map do |i|
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "north", "south"], pool: pool),
            Querious::Columnar::Float64Array.from_values([10.0 + i, 20.0 + i, 30.0 + i, 40.0 + i], pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end
        t1 = s1.register_batches("sales", schema, b1s)

        s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
        b2s = (0...5).map do |i|
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "north", "south"], pool: pool),
            Querious::Columnar::Float64Array.from_values([100.0 + i, 200.0 + i, 300.0 + i, 400.0 + i], pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end
        t2 = s2.register_batches("sales", schema, b2s)

        # Tiny shuffle_memory_budget (256 bytes) forces disk spill!
        w1 = Querious::Distributed::FlightWorkerNode.new(
          "spill-w1", s1, port: 0, exec_ctx: ctx,
          stage_ttl: 60.milliseconds, reap_interval: 20.milliseconds,
          disk_manager: dm1, shuffle_memory_budget: 256_i64,
        )
        w2 = Querious::Distributed::FlightWorkerNode.new(
          "spill-w2", s2, port: 0, exec_ctx: ctx,
          stage_ttl: 60.milliseconds, reap_interval: 20.milliseconds,
          disk_manager: dm2, shuffle_memory_budget: 256_i64,
        )
        [w1, w2].each(&.start)

        coord = Querious::Distributed::DistributedCoordinator.new([w1.endpoint, w2.endpoint], execution_context: ctx)
        begin
          # 1. Execute hash-repartitioned shuffle stage across 2 partitions with spilling enabled
          plan_sess = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          plan_sess.register_table("sales", Querious::Distributed::SchemaOnlyTable.new(schema))
          parts = coord.execute_shuffle_stage(
            num_partitions: 2,
            pool: pool,
            plan: plan_sess.sql("SELECT region, amount FROM sales").build,
            hash_key_columns: [0],
          )
          begin
            # Verify disk spill actually occurred on both workers!
            w1.service.shuffle_spilled_bytes.should be > 0_i64
            w2.service.shuffle_spilled_bytes.should be > 0_i64
            w1.service.shuffle_spill_files_count.should be > 0_i64
            w2.service.shuffle_spill_files_count.should be > 0_i64

            # Verify all 40 rows (20 per worker) streamed back accurately with disjoint hash keys!
            total_rows = 0
            sum_amt = 0.0
            part_keys = Array(Set(String)).new(2) { Set(String).new }
            parts.each_with_index do |p_batches, pid|
              p_batches.each do |b|
                r_col = b["region"].as(Querious::Columnar::Utf8ViewArray)
                a_col = b["amount"].as(Querious::Columnar::Float64Array)
                b.row_count.times do |r|
                  part_keys[pid] << r_col[r].not_nil!
                  sum_amt += a_col[r].not_nil!
                  total_rows += 1
                end
              end
            end
            total_rows.should eq(40)
            (part_keys[0] & part_keys[1]).empty?.should be_true
            # Expected sum: 5*(10+20+30+40) + 4*(0+1+2+3+4) + 5*(100+200+300+400) + 4*(0+1+2+3+4)
            # = 500 + 40 + 5000 + 40 = 5580.0
            sum_amt.should be_close(5580.0, 1e-6)
          ensure
            parts.each { |p| p.each(&.release) }
          end

          # Spill files MUST be cleaned up immediately on clear_stage!
          dm1.active_spill_files.should eq(0_i64)
          dm2.active_spill_files.should eq(0_i64)

          # 2. Verify orphan spilled shuffle stage is cleaned up automatically on TTL eviction!
          orphan = Querious::Distributed::StageRequest.new(
            stage_id: "orphan-spilled",
            sql: "SELECT region, amount FROM sales",
            num_partitions: 2,
            hash_key_columns: [0],
          )
          coord.client_pool.with_client(w1.host, w1.port) do |c|
            c.do_action(Querious::Flight::Action.new("execute_stage", orphan.to_proto))
          end
          dm1.active_spill_files.should be > 0_i64

          sleep 120.milliseconds
          w1.service.active_stage_count.should eq(0)
          dm1.active_spill_files.should eq(0_i64)
        ensure
          coord.close
          [w1, w2].each(&.stop)
          t1.release
          t2.release
        end
      ensure
        dm1.cleanup
        dm2.cleanup
      end
    end
  end

  it "splits time-range queries in parallel and caches immutable historical sub-windows in a byte-bounded LRU QueryResultCache with zero leaks" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-frontend-spec", maximum: 4)
      hour_ns = 1.hour.total_nanoseconds.to_i64
      base_ns = 1_700_000_000_000_000_000_i64 - (1_700_000_000_000_000_000_i64 % hour_ns)

      # 1. Unit-check TimeRangeSplitter alignment (aligned & unaligned boundaries)
      aligned_wins = Querious::Distributed::TimeRangeSplitter.split(base_ns, base_ns + 3_i64 * hour_ns, 1.hour)
      aligned_wins.size.should eq(3)
      aligned_wins.all?(&.aligned?).should be_true
      aligned_wins[0].start_ns.should eq(base_ns)
      aligned_wins[0].end_ns.should eq(base_ns + hour_ns)
      aligned_wins[2].end_ns.should eq(base_ns + 3_i64 * hour_ns)

      unaligned_wins = Querious::Distributed::TimeRangeSplitter.split(base_ns + 15.minutes.total_nanoseconds.to_i64, base_ns + 2_i64 * hour_ns + 30.minutes.total_nanoseconds.to_i64, 1.hour)
      unaligned_wins.size.should eq(3)
      unaligned_wins[0].aligned?.should be_false
      unaligned_wins[1].aligned?.should be_true # interior aligned bucket [base+1h, base+2h)
      unaligned_wins[2].aligned?.should be_false

      # 2. Unit-check LRU QueryResultCache byte cap, safety lag, eviction, & zero leaks
      lru_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      # Each 64-row Int64 batch is 512 bytes; max_bytes = 1100 holds at most 2 entries!
      lru = Querious::Distributed::QueryResultCache.new(max_bytes: 1100_i64, cache_safety_lag: 5.minutes)
      now_ns = base_ns + 4_i64 * hour_ns
      begin
        b_a = Querious::Columnar::RecordBatch.new(lru_schema, [Querious::Columnar::Int64Array.from_values(Array(Int64).new(64, 1_i64), pool: pool)] of Querious::Columnar::ColumnArray)
        b_b = Querious::Columnar::RecordBatch.new(lru_schema, [Querious::Columnar::Int64Array.from_values(Array(Int64).new(64, 2_i64), pool: pool)] of Querious::Columnar::ColumnArray)
        b_c = Querious::Columnar::RecordBatch.new(lru_schema, [Querious::Columnar::Int64Array.from_values(Array(Int64).new(64, 3_i64), pool: pool)] of Querious::Columnar::ColumnArray)
        begin
          k1 = Querious::Distributed::QueryCacheKey.new("t1", 100_u64, base_ns, base_ns + hour_ns)
          k2 = Querious::Distributed::QueryCacheKey.new("t1", 100_u64, base_ns + hour_ns, base_ns + 2_i64 * hour_ns)
          k3 = Querious::Distributed::QueryCacheKey.new("t1", 100_u64, base_ns + 2_i64 * hour_ns, base_ns + 3_i64 * hour_ns)
          k_recent = Querious::Distributed::QueryCacheKey.new("t1", 100_u64, base_ns + 3_i64 * hour_ns, now_ns)

          # Recent bucket within cache_safety_lag MUST NOT be cached!
          lru.put(k_recent, lru_schema, [b_a], now_ns: now_ns).should be_false
          lru.skipped_mutable_count.should eq(1_i64)

          # Insert k1 and k2 (both fit within 1100 bytes)
          lru.put(k1, lru_schema, [b_a], now_ns: now_ns).should be_true
          lru.put(k2, lru_schema, [b_b], now_ns: now_ns).should be_true
          lru.entry_count.should eq(2)

          # Touch k1 so k2 becomes LRU!
          got_k1 = lru.get(k1).not_nil!
          got_k1[1].each(&.release)

          # Insert k3 -> MUST evict k2 (not k1!) and release k2's off-GC buffers
          lru.put(k3, lru_schema, [b_c], now_ns: now_ns).should be_true
          lru.eviction_count.should eq(1_i64)
          lru.entry_count.should eq(2)
          lru.get(k2).should be_nil
          got_k1_again = lru.get(k1).not_nil!
          got_k1_again[1].each(&.release)
        ensure
          b_a.release
          b_b.release
          b_c.release
        end
      ensure
        lru.close
      end

      # 3. End-to-end QueryFrontend parallel time-range splitting + Partial->Final merge + LRU caching
      ev_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # 4 hourly buckets across 2 workers:
      #   h0 [base+0h, base+1h): east=10 (w1), west=20 (w2)  [historical -> cached]
      #   h1 [base+1h, base+2h): east=30 (w1), east=40 (w2)  [historical -> cached]
      #   h2 [base+2h, base+3h): west=50 (w1), east=60 (w2)  [historical -> cached]
      #   h3 [base+3h, base+4h): east=70 (w1), west=80 (w2)  [recent within safety_lag -> NOT cached]
      s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t1 = s1.register_batches("events", ev_schema, [Querious::Columnar::RecordBatch.new(ev_schema, [
        Querious::Columnar::Int64Array.from_values([
          base_ns + 100_i64,
          base_ns + hour_ns + 100_i64,
          base_ns + 2_i64 * hour_ns + 100_i64,
          base_ns + 3_i64 * hour_ns + 100_i64,
        ], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["east", "east", "west", "east"], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 30.0, 50.0, 70.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t2 = s2.register_batches("events", ev_schema, [Querious::Columnar::RecordBatch.new(ev_schema, [
        Querious::Columnar::Int64Array.from_values([
          base_ns + 200_i64,
          base_ns + hour_ns + 200_i64,
          base_ns + 2_i64 * hour_ns + 200_i64,
          base_ns + 3_i64 * hour_ns + 200_i64,
        ], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["west", "east", "east", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([20.0, 40.0, 60.0, 80.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      w1 = Querious::Distributed::FlightWorkerNode.new("fe-w1", s1, port: 0, exec_ctx: ctx)
      w2 = Querious::Distributed::FlightWorkerNode.new("fe-w2", s2, port: 0, exec_ctx: ctx)
      [w1, w2].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new([w1.endpoint, w2.endpoint], execution_context: ctx)
      frontend = Querious::Distributed::QueryFrontend.new(
        coord,
        split_interval: 1.hour,
        max_parallel_splits: 4,
        max_cache_bytes: 16_i64 * 1024 * 1024,
        cache_safety_lag: 10.minutes,
      )

      begin
        # Run 1: cold cache -> 0 hits, 4 misses; 3 historical buckets cached, h3 skipped (mutable!)
        q1 = frontend.execute_time_range(
          "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt, AVG(amount) AS av FROM events GROUP BY region ORDER BY region ASC",
          start_ns: base_ns,
          end_ns: base_ns + 4_i64 * hour_ns,
          time_column: "ts",
          tenant_id: "acme",
          pool: pool,
          now_ns: base_ns + 4_i64 * hour_ns,
        )
        begin
          q1.windows.size.should eq(4)
          q1.cache_hits.should eq(0)
          q1.cache_misses.should eq(4)
          frontend.cache.entry_count.should eq(3) # h0, h1, h2 cached; h3 mutable!
          frontend.cache.skipped_mutable_count.should eq(1_i64)

          # east: 10+30+40+60+70 = 210 (cnt=5, avg=42.0); west: 20+50+80 = 150 (cnt=3, avg=50.0)
          b = q1.batches[0]
          b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
          b["total"].as(Querious::Columnar::Float64Array).to_a.should eq([210.0, 150.0])
          b["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([5_i64, 3_i64])
          b["av"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(42.0, 1e-6)
          b["av"].as(Querious::Columnar::Float64Array)[1].not_nil!.should be_close(50.0, 1e-6)
        ensure
          q1.release
        end

        # Run 2: same query (different whitespace -> identical normalized_query_hash!)
        # MUST hit cache for all 3 historical buckets and miss ONLY the mutable recent bucket!
        q2 = frontend.execute_time_range(
          "  SELECT  region,  SUM(amount) AS total, COUNT(*) AS cnt, AVG(amount) AS av  FROM events  GROUP BY region  ORDER BY region ASC ",
          start_ns: base_ns,
          end_ns: base_ns + 4_i64 * hour_ns,
          time_column: "ts",
          tenant_id: "acme",
          pool: pool,
          now_ns: base_ns + 4_i64 * hour_ns,
        )
        begin
          q2.cache_hits.should eq(3)
          q2.cache_misses.should eq(1)
          frontend.cache.hit_count.should eq(3_i64)
          b2 = q2.batches[0]
          b2["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
          b2["total"].as(Querious::Columnar::Float64Array).to_a.should eq([210.0, 150.0])
          b2["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([5_i64, 3_i64])
        ensure
          q2.release
        end

        # Run 3: different tenant_id MUST NOT hit acme's cache entries!
        q3 = frontend.execute_time_range(
          "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt, AVG(amount) AS av FROM events GROUP BY region ORDER BY region ASC",
          start_ns: base_ns,
          end_ns: base_ns + 4_i64 * hour_ns,
          time_column: "ts",
          tenant_id: "other-tenant",
          pool: pool,
          now_ns: base_ns + 4_i64 * hour_ns,
        )
        begin
          q3.cache_hits.should eq(0)
          q3.cache_misses.should eq(4)
        ensure
          q3.release
        end
      ensure
        frontend.close
        coord.close
        [w1, w2].each(&.stop)
        t1.release
        t2.release
      end
    end
  end

  it "prevents QueryFrontend double-release UAF on merge failure, isolates cache keys by time_column/include_cold, invalidates per tenant, and runs Window/SetOp over the full range" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-rg3-frontend", maximum: 4)
      hour_ns = 3_600_000_000_000_i64
      base_ns = 1_700_000_000_000_000_000_i64 - (1_700_000_000_000_000_000_i64 % hour_ns)
      now_ns = base_ns + 10_i64 * hour_ns # all 3 hours are historical/cacheable

      # 1. QueryCacheKey includes time_column and include_cold; invalidate_tenant releases deterministically
      k_a1 = Querious::Distributed::QueryCacheKey.new("tenant-a", 123_u64, base_ns, base_ns + hour_ns, time_column: "ts", include_cold: false)
      k_a2 = Querious::Distributed::QueryCacheKey.new("tenant-a", 123_u64, base_ns, base_ns + hour_ns, time_column: "ingest_ts", include_cold: false)
      k_a3 = Querious::Distributed::QueryCacheKey.new("tenant-a", 123_u64, base_ns, base_ns + hour_ns, time_column: "ts", include_cold: true)
      k_b1 = Querious::Distributed::QueryCacheKey.new("tenant-b", 123_u64, base_ns, base_ns + hour_ns, time_column: "ts", include_cold: false)
      k_a1.should_not eq(k_a2)
      k_a1.should_not eq(k_a3)
      k_a2.should_not eq(k_a3)

      c_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      cache = Querious::Distributed::QueryResultCache.new(max_bytes: 1_048_576_i64, cache_safety_lag: 5.minutes)
      begin
        b1 = Querious::Columnar::RecordBatch.new(c_schema, [Querious::Columnar::Int64Array.from_values([1_i64], pool: pool)] of Querious::Columnar::ColumnArray)
        b2 = Querious::Columnar::RecordBatch.new(c_schema, [Querious::Columnar::Int64Array.from_values([2_i64], pool: pool)] of Querious::Columnar::ColumnArray)
        b3 = Querious::Columnar::RecordBatch.new(c_schema, [Querious::Columnar::Int64Array.from_values([3_i64], pool: pool)] of Querious::Columnar::ColumnArray)
        begin
          cache.put(k_a1, c_schema, [b1], now_ns: now_ns).should be_true
          cache.put(k_a2, c_schema, [b2], now_ns: now_ns).should be_true
          cache.put(k_b1, c_schema, [b3], now_ns: now_ns).should be_true
          cache.entry_count.should eq(3)

          evicted = cache.invalidate_tenant("tenant-a")
          evicted.should eq(2)
          cache.entry_count.should eq(1)
          cache.get(k_a1).should be_nil
          cache.get(k_a2).should be_nil
          got_b = cache.get(k_b1).not_nil!
          got_b[1][0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64])
          got_b[1].each(&.release)

          cache.invalidate_tenant("tenant-b").should eq(1)
          cache.entry_count.should eq(0)
          cache.current_bytes.should eq(0_i64)
        ensure
          b1.release
          b2.release
          b3.release
        end
      ensure
        cache.close
      end

      # 2. Live QueryFrontend tests across 2 hot workers + 1 cold worker
      ev_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ingest_ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])
      set_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t1 = s1.register_batches("events", ev_schema, [Querious::Columnar::RecordBatch.new(ev_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 100_i64, base_ns + hour_ns + 100_i64, base_ns + 2_i64 * hour_ns + 100_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([base_ns + 100_i64, base_ns + 100_i64, base_ns + 100_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east"], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      ta1 = s1.register_batches("set_a", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 100_i64, base_ns + hour_ns + 100_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alpha", "beta"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tb1 = s1.register_batches("set_b", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + hour_ns + 200_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alpha"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t2 = s2.register_batches("events", ev_schema, [Querious::Columnar::RecordBatch.new(ev_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 200_i64, base_ns + hour_ns + 200_i64, base_ns + 2_i64 * hour_ns + 200_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([base_ns + 200_i64, base_ns + 200_i64, base_ns + 200_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["west", "east", "west"], pool: pool),
        Querious::Columnar::Float64Array.from_values([40.0, 50.0, 60.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      ta2 = s2.register_batches("set_a", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 2_i64 * hour_ns + 100_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["gamma"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tb2 = s2.register_batches("set_b", set_schema, [Querious::Columnar::RecordBatch.new(set_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 2_i64 * hour_ns + 200_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["delta"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s_cold = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_cold = s_cold.register_batches("events", ev_schema, [Querious::Columnar::RecordBatch.new(ev_schema, [
        Querious::Columnar::Int64Array.from_values([base_ns + 300_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([base_ns + 300_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["east"], pool: pool),
        Querious::Columnar::Float64Array.from_values([1000.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      w1 = Querious::Distributed::FlightWorkerNode.new("rg3-fe-1", s1, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::Ingester)
      w2 = Querious::Distributed::FlightWorkerNode.new("rg3-fe-2", s2, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::Ingester)
      wc = Querious::Distributed::FlightWorkerNode.new("rg3-fe-cold", s_cold, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::QueryWorker)
      [w1, w2, wc].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new(
        [w1.endpoint, w2.endpoint],
        cold_endpoints: [wc.endpoint],
        execution_context: ctx,
      )
      frontend = Querious::Distributed::QueryFrontend.new(
        coord,
        split_interval: 1.hour,
        max_parallel_splits: 4,
        max_cache_bytes: 16_i64 * 1024 * 1024,
        cache_safety_lag: 5.minutes,
      )

      begin
        # 2a. Same SQL with different time_column or include_cold MUST NOT collide in cache!
        r_ts = frontend.execute_time_range(
          "SELECT SUM(amount) AS s FROM events",
          start_ns: base_ns,
          end_ns: base_ns + hour_ns,
          time_column: "ts",
          tenant_id: "t1",
          pool: pool,
          now_ns: now_ns,
          include_cold: false,
        )
        begin
          r_ts.cache_hits.should eq(0)
          r_ts.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([50.0]) # 10 + 40
        ensure
          r_ts.release
        end

        r_ingest = frontend.execute_time_range(
          "SELECT SUM(amount) AS s FROM events",
          start_ns: base_ns,
          end_ns: base_ns + hour_ns,
          time_column: "ingest_ts",
          tenant_id: "t1",
          pool: pool,
          now_ns: now_ns,
          include_cold: false,
        )
        begin
          r_ingest.cache_hits.should eq(0)
          r_ingest.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([210.0]) # all 6 hot rows
        ensure
          r_ingest.release
        end

        r_cold = frontend.execute_time_range(
          "SELECT SUM(amount) AS s FROM events",
          start_ns: base_ns,
          end_ns: base_ns + hour_ns,
          time_column: "ts",
          tenant_id: "t1",
          pool: pool,
          now_ns: now_ns,
          include_cold: true,
        )
        begin
          r_cold.cache_hits.should eq(0)
          r_cold.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([1050.0]) # 10 + 40 + 1000
        ensure
          r_cold.release
        end

        # 2b. No double-release UAF when merge_subwindow_batches raises AFTER caching partial batches!
        # `MIN(region)` cannot be pushed below Aggregate, so Stage-1 partial batches succeed and are
        # cached, then coordinator FinalAggregate + HAVING CAST(MIN(region) AS BIGINT) raises in merge!
        bad_sql = "SELECT region, SUM(amount) AS s FROM events GROUP BY region HAVING CAST(MIN(region) AS BIGINT) > 0"
        expect_raises(Exception) do
          frontend.execute_time_range(
            bad_sql,
            start_ns: base_ns,
            end_ns: base_ns + 2_i64 * hour_ns,
            time_column: "ts",
            tenant_id: "uaf-tenant",
            pool: pool,
            now_ns: now_ns,
          )
        end
        # Cached partial batches MUST still be valid (refcount == 1, NOT freed by a duplicate release!)
        bad_hash = Querious::Distributed::QueryFrontend.normalize_query_hash(bad_sql)
        bad_key = Querious::Distributed::QueryCacheKey.new("uaf-tenant", bad_hash, base_ns, base_ns + hour_ns, time_column: "ts", include_cold: false)
        cached_partial = frontend.cache.get(bad_key).not_nil!
        cached_partial[1].sum(&.row_count).should be > 0
        cached_partial[1].each(&.release)
        frontend.cache.invalidate_tenant("uaf-tenant").should eq(2)

        # 2c. DistributedWindow over multi-hour range runs over FULL [start_ns, end_ns) (never resetting ROW_NUMBER per bucket!)
        win_res = frontend.execute_time_range(
          "SELECT ts, ROW_NUMBER() OVER (ORDER BY ts ASC) AS rn FROM events ORDER BY ts ASC",
          start_ns: base_ns,
          end_ns: base_ns + 3_i64 * hour_ns,
          time_column: "ts",
          tenant_id: "t-win",
          pool: pool,
          now_ns: now_ns,
        )
        begin
          win_res.windows.size.should eq(1)
          rns = [] of Int64
          win_res.batches.each do |b|
            arr = b["rn"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |r| rns << arr[r].not_nil! }
          end
          rns.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])
        ensure
          win_res.release
        end

        # 2d. DistributedSetOp (EXCEPT) over multi-hour range runs over FULL [start_ns, end_ns):
        # "alpha" appears in set_a (hour 0) and in set_b (hour 1) -> MUST be excluded!
        except_res = frontend.execute_time_range(
          "SELECT tag FROM set_a WHERE ts >= {{start_ns}} AND ts < {{end_ns}} EXCEPT SELECT tag FROM set_b WHERE ts >= {{start_ns}} AND ts < {{end_ns}} ORDER BY tag ASC",
          start_ns: base_ns,
          end_ns: base_ns + 3_i64 * hour_ns,
          time_column: "ts",
          tenant_id: "t-setop",
          pool: pool,
          now_ns: now_ns,
        )
        begin
          except_res.windows.size.should eq(1)
          tags = [] of String
          except_res.batches.each do |b|
            arr = b["tag"].as(Querious::Columnar::Utf8ViewArray)
            b.row_count.times { |r| tags << arr[r].not_nil! }
          end
          tags.should eq(["beta", "gamma"])
        ensure
          except_res.release
        end
      ensure
        frontend.close
        coord.close
        [w1, w2, wc].each(&.stop)
        [t1, ta1, tb1, t2, ta2, tb2, t_cold].each(&.release)
      end
    end
  end

  it "recreates a fresh DoPut stream on BroadcastHashJoin stale-connection retry instead of broadcasting 0 rows" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-rg3-bcast-retry", maximum: 4)

      sales_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("res_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])
      res_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("res_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("service", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      t_sales = s1.register_batches("sales", sales_schema, [Querious::Columnar::RecordBatch.new(sales_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 25.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      t_res = s1.register_batches("resources", res_schema, [Querious::Columnar::RecordBatch.new(res_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["auth", "billing"], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      worker = Querious::Distributed::FlightWorkerNode.new("bcast-w1", s1, port: 0, exec_ctx: ctx)
      worker.start

      # Transparent TCP proxy that drops connection #1 mid-DoPut to force FlightClientPool reconnect retry!
      proxy = TCPServer.new("127.0.0.1", 0)
      proxy_port = proxy.local_address.port
      proxy_closed = Atomic(Bool).new(false)
      doput_dropped = Atomic(Bool).new(false)

      spawn do
        while !proxy_closed.get
          accepted = proxy.accept?
          break unless accepted
          cli_sock = accepted
          spawn do
            srv : TCPSocket? = nil
            begin
              srv_sock = TCPSocket.new("127.0.0.1", worker.port)
              srv = srv_sock
              srv_sock.tcp_nodelay = true
              cli_sock.tcp_nodelay = true

              # Server -> Client pump
              spawn do
                buf = Bytes.new(8192)
                begin
                  loop do
                    n = srv_sock.read(buf)
                    break if n == 0
                    cli_sock.write(buf[0, n])
                    cli_sock.flush
                  end
                rescue
                ensure
                  cli_sock.close rescue nil
                end
              end

              # Client -> Server pump (inject fault on first DoPut frame!)
              buf = Bytes.new(8192)
              loop do
                n = cli_sock.read(buf)
                break if n == 0
                slice = buf[0, n]
                if !doput_dropped.get && String.new(slice).includes?("DoPut")
                  if !doput_dropped.swap(true)
                    cli_sock.close rescue nil
                    srv_sock.close rescue nil
                    break
                  end
                end
                srv_sock.write(slice)
                srv_sock.flush
              end
            rescue
            ensure
              cli_sock.close rescue nil
              srv.try { |s| s.close rescue nil }
            end
          end
        end
      end

      proxy_ep = Querious::Distributed::WorkerEndpoint.new("bcast-w1", "127.0.0.1", proxy_port)
      coord = Querious::Distributed::DistributedCoordinator.new([proxy_ep], execution_context: ctx)
      begin
        res = coord.execute_distributed_query(
          "SELECT r.service, s.amount FROM sales s JOIN resources r ON s.res_id = r.res_id ORDER BY r.service ASC",
          pool: pool,
        )
        begin
          doput_dropped.get.should be_true
          res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::BroadcastHashJoin)
          res.row_count.should eq(2_i64)
          res.batches[0]["service"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["auth", "billing"])
          res.batches[0]["amount"].as(Querious::Columnar::Float64Array).to_a.should eq([10.0, 25.0])
        ensure
          res.release
        end
      ensure
        coord.close
        proxy_closed.set(true)
        proxy.close rescue nil
        worker.stop
        t_sales.release
        t_res.release
      end
    end
  end

  it "safely handles nested joins & windows in DistributedPlanner and preserves join.interval in StageMode::PartitionedJoin" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-rg3-planner", maximum: 4)

      a_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("va", Querious::Columnar::DataType.int64, nullable: false),
      ])
      b_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("vb", Querious::Columnar::DataType.int64, nullable: false),
      ])
      c_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("vc", Querious::Columnar::DataType.int64, nullable: false),
      ])

      s1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      ta1 = s1.register_batches("tbl_a", a_schema, [Querious::Columnar::RecordBatch.new(a_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_i64, 500_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([10_i64, 20_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tb1 = s1.register_batches("tbl_b", b_schema, [Querious::Columnar::RecordBatch.new(b_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_i64], pool: pool), # |500 - 100| = 400 > 10!
        Querious::Columnar::Int64Array.from_values([200_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tc1 = s1.register_batches("tbl_c", c_schema, [Querious::Columnar::RecordBatch.new(c_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([1000_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      s2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      ta2 = s2.register_batches("tbl_a", a_schema, [Querious::Columnar::RecordBatch.new(a_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([105_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([30_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tb2 = s2.register_batches("tbl_b", b_schema, [Querious::Columnar::RecordBatch.new(b_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([102_i64], pool: pool), # within [-10, +10] of 100 and 105!
        Querious::Columnar::Int64Array.from_values([100_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])
      tc2 = s2.register_batches("tbl_c", c_schema, [Querious::Columnar::RecordBatch.new(c_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([2000_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)])

      w1 = Querious::Distributed::FlightWorkerNode.new("pl-w1", s1, port: 0, exec_ctx: ctx)
      w2 = Querious::Distributed::FlightWorkerNode.new("pl-w2", s2, port: 0, exec_ctx: ctx)
      [w1, w2].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new([w1.endpoint, w2.endpoint], execution_context: ctx)
      begin
        # 1. Nested 3-way join: find_join_split must NOT treat non-pushable inner Join as a single pushable leaf;
        # fallback must compute exact cross-worker 3-way join!
        j3_res = coord.execute_distributed_query(
          "SELECT a.k, a.va, b.vb, c.vc FROM tbl_a a JOIN tbl_b b ON a.k = b.k JOIN tbl_c c ON a.k = c.k ORDER BY a.va ASC",
          pool: pool,
        )
        begin
          j3_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::ScanOnly)
          j3_res.row_count.should eq(3_i64)
          j3_res.batches[0]["va"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64, 30_i64])
          j3_res.batches[0]["vb"].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, 200_i64, 100_i64])
          j3_res.batches[0]["vc"].as(Querious::Columnar::Int64Array).to_a.should eq([1000_i64, 2000_i64, 1000_i64])
        ensure
          j3_res.release
        end

        # 2. Nested Window over Window: worker_plan must be a pure pushable leaf (NOT an inner Window!)
        nested_win_res = coord.execute_distributed_query(
          "SELECT k, va, rn, ROW_NUMBER() OVER (ORDER BY rn DESC) AS rn2 FROM (SELECT k, va, ROW_NUMBER() OVER (ORDER BY va ASC) AS rn FROM tbl_a) sub ORDER BY va ASC",
          pool: pool,
        )
        begin
          nested_win_res.plan.worker_plan.is_a?(Querious::Plan::Window).should be_false
          rns = nested_win_res.batches[0]["rn"].as(Querious::Columnar::Int64Array).to_a
          rn2s = nested_win_res.batches[0]["rn2"].as(Querious::Columnar::Int64Array).to_a
          rns.should eq([1_i64, 2_i64, 3_i64])
          rn2s.should eq([3_i64, 2_i64, 1_i64])
        ensure
          nested_win_res.release
        end

        # 3. StageMode::PartitionedJoin preserves join.interval (SymmetricHashJoinExec)!
        # k=1: left ts=100,105 vs right ts=102 -> diff -2, +3 (inside [-10, 10] -> 2 matches!)
        # k=2: left ts=500 vs right ts=100 -> diff +400 (OUTSIDE [-10, 10] -> 0 matches!)
        iv_scan_a = Querious::Plan::TableScan.new("tbl_a", Querious::Distributed::SchemaOnlyTable.new(a_schema))
        iv_scan_b = Querious::Plan::TableScan.new("tbl_b", Querious::Distributed::SchemaOnlyTable.new(b_schema))
        iv_bound = Querious::IntervalBound.new("ts", "ts", -10_i64, 10_i64)
        iv_join = Querious::Plan::Join.new(iv_scan_a, iv_scan_b, [{"k", "k"}], Querious::JoinType::Inner, interval: iv_bound)
        iv_res = coord.execute_distributed_query(iv_join, pool: pool)
        begin
          iv_res.plan.stage_kind.should eq(Querious::Distributed::DistributedStageKind::PartitionedHashJoin)
          iv_res.row_count.should eq(2_i64)
          vas = [] of Int64
          iv_res.batches.each do |b|
            arr = b["va"].as(Querious::Columnar::Int64Array)
            b.row_count.times { |r| vas << arr[r].not_nil! }
          end
          vas.sort.should eq([10_i64, 30_i64])
        ensure
          iv_res.release
        end
      ensure
        coord.close
        [w1, w2].each(&.stop)
        [ta1, tb1, tc1, ta2, tb2, tc2].each(&.release)
      end
    end
  end

  it "distinguishes nil vs empty assigned_files and never sends unrestricted cold scans to workers absent from worker_splits" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("dist-rg3-empty-splits", maximum: 4)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # 1. AssignedFilesContext distinguishes nil (unrestricted) vs empty Set/Array (0 files!)
      Querious::Distributed::AssignedFilesContext.with_files(nil.as(Array(String)?)) do
        Querious::Distributed::AssignedFilesContext.current.should be_nil
      end
      Querious::Distributed::AssignedFilesContext.with_files(Set(String).new) do
        Querious::Distributed::AssignedFilesContext.current.should eq([] of String)
      end

      # 2. StageRequest preserves explicit empty assigned_files over protobuf!
      unrestricted_req = Querious::Distributed::StageRequest.from_proto(
        Querious::Distributed::StageRequest.new(stage_id: "s-unr", sql: "SELECT 1").to_proto
      )
      unrestricted_req.has_assigned_files?.should be_false
      unrestricted_req.effective_assigned_files.should be_nil

      empty_split_req = Querious::Distributed::StageRequest.from_proto(
        Querious::Distributed::StageRequest.new(stage_id: "s-emp", sql: "SELECT 1").with_assigned_files([] of String).to_proto
      )
      empty_split_req.has_assigned_files?.should be_true
      empty_split_req.effective_assigned_files.should eq([] of String)

      # 3. Cluster with 2 hot+cold (NodeRole::All) workers + 1 cold QueryWorker, all mounting the same 4 cold files!
      all_files = ["f0.parquet", "f1.parquet", "f2.parquet", "f3.parquet"]
      cold_tables = [] of Querious::Distributed::ShardedColdTable

      make_cold_table = -> do
        fm = {} of String => Array(Querious::Columnar::RecordBatch)
        all_files.each_with_index do |path, idx|
          fm[path] = [Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Utf8ViewArray.from_values([idx.even? ? "east" : "west"], pool: pool),
            Querious::Columnar::Float64Array.from_values([(idx + 1).to_f64 * 10.0], pool: pool),
          ] of Querious::Columnar::ColumnArray)]
        end
        ct = Querious::Distributed::ShardedColdTable.new(schema, fm)
        cold_tables << ct
        ct
      end

      s_hot = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      s_hot.register_table("cold_tbl", make_cold_table.call)
      s_c1 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      s_c1.register_table("cold_tbl", make_cold_table.call)
      s_c2 = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))
      s_c2.register_table("cold_tbl", make_cold_table.call)

      w_hot = Querious::Distributed::FlightWorkerNode.new("hot-1", s_hot, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::Ingester)
      w_c1 = Querious::Distributed::FlightWorkerNode.new("cold-1", s_c1, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::QueryWorker)
      w_c2 = Querious::Distributed::FlightWorkerNode.new("cold-2", s_c2, port: 0, exec_ctx: ctx, role: Querious::Cluster::NodeRole::QueryWorker)
      [w_hot, w_c1, w_c2].each(&.start)

      coord = Querious::Distributed::DistributedCoordinator.new(
        [w_hot.endpoint],
        cold_endpoints: [w_c1.endpoint, w_c2.endpoint],
        execution_context: ctx,
      )
      begin
        # 3a. include_cold: true with single cold_files: ["f0.parquet"] -> ONLY f0 scanned ONCE (hot-1 & unassigned cold worker scan 0 cold files!)
        agg_one = coord.execute_distributed_query(
          "SELECT region, SUM(amount) AS s FROM cold_tbl GROUP BY region",
          pool: pool,
          include_cold: true,
          cold_files: ["f0.parquet"],
        )
        begin
          agg_one.row_count.should eq(1_i64)
          agg_one.batches[0]["s"].as(Querious::Columnar::Float64Array).to_a.should eq([10.0])
          cold_tables.flat_map(&.scanned_files).should eq(["f0.parquet"])
        ensure
          agg_one.release
        end

        # 3b. Direct DoGet path (ScanOnly / GlobalSort) with single cold_files: ["f1.parquet"] -> ONLY f1 scanned ONCE!
        cold_tables.each(&.reset_scanned_files)
        scan_one = coord.execute_distributed_query(
          "SELECT region, amount FROM cold_tbl ORDER BY amount ASC",
          pool: pool,
          include_cold: true,
          cold_files: ["f1.parquet"],
        )
        begin
          scan_one.row_count.should eq(1_i64)
          scan_one.batches[0]["amount"].as(Querious::Columnar::Float64Array).to_a.should eq([20.0])
          cold_tables.flat_map(&.scanned_files).should eq(["f1.parquet"])
        ensure
          scan_one.release
        end

        # 3c. include_cold: true with explicit empty cold_files: [] -> 0 files scanned, 0 rows returned!
        cold_tables.each(&.reset_scanned_files)
        empty_res = coord.execute_distributed_query(
          "SELECT region, amount FROM cold_tbl",
          pool: pool,
          include_cold: true,
          cold_files: [] of String,
        )
        begin
          empty_res.row_count.should eq(0_i64)
          cold_tables.flat_map(&.scanned_files).should be_empty
        ensure
          empty_res.release
        end

        # 3d. Aggregate with explicit empty cold_files: [] -> 0 files scanned!
        cold_tables.each(&.reset_scanned_files)
        empty_agg = coord.execute_distributed_query(
          "SELECT region, SUM(amount) AS s FROM cold_tbl GROUP BY region",
          pool: pool,
          include_cold: true,
          cold_files: [] of String,
        )
        begin
          empty_agg.row_count.should eq(0_i64)
          cold_tables.flat_map(&.scanned_files).should be_empty
        ensure
          empty_agg.release
        end
      ensure
        coord.close
        [w_hot, w_c1, w_c2].each(&.stop)
        cold_tables.each(&.release)
      end
    end
  end
end
