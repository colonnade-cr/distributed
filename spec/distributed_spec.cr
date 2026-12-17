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
end
