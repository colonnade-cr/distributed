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
end
