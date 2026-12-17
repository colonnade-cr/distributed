require "base64"
require "querious-flight"
require "querious-substrait"
require "querious-cluster"
require "querious-engine"
require "./planner"

module Querious
  # Multi-stage distributed query execution engine layered over Querious's
  # Apache Arrow Flight HTTP/2 gRPC transport (`Querious::Flight`),
  # Substrait Protobuf plan serialization (`Querious::Substrait`), and
  # cluster gossip topology (`Querious::Cluster`).
  module Distributed
    # Network address and identity of a remote distributed worker node.
    struct WorkerEndpoint
      getter worker_id : String
      getter host : String
      getter port : Int32
      getter role : Cluster::NodeRole

      def initialize(
        @worker_id : String,
        @host : String,
        @port : Int32,
        @role : Cluster::NodeRole = Cluster::NodeRole::All,
      )
      end

      def self.from_peer(peer : Cluster::PeerInfo) : WorkerEndpoint
        cleaned = peer.query_addr.sub(/\Agrpc(?:\+tls)?:\/\//, "")
        colon = cleaned.rindex(':') || raise Error.new("Invalid peer query_addr #{peer.query_addr.inspect}")
        host = cleaned[0...colon]
        port = cleaned[(colon + 1)..].to_i? || raise Error.new("Invalid peer port in #{peer.query_addr.inspect}")
        new(peer.node_id, host, port, peer.role)
      end

      def uri : String
        "grpc://#{@host}:#{@port}"
      end

      def to_s(io : IO) : Nil
        io << @worker_id << '@' << @host << ':' << @port
      end
    end

    # Execution mode for `DoAction("execute_stage")` on a distributed worker.
    enum StageMode : Int32
      Normal           = 0
      PartialAggregate = 1
      FinalAggregate   = 2
    end

    # Upstream shuffle partition reference passed to Stage-2 reduce workers
    # during Worker-to-Worker Hash Shuffle execution.
    struct UpstreamShuffleSource
      getter worker_id : String
      getter host : String
      getter port : Int32
      getter ticket : String

      def initialize(@worker_id : String, @host : String, @port : Int32, @ticket : String)
      end

      def to_proto : Bytes
        w = Substrait::ProtoWriter.new
        w.write_string_field(1, @worker_id)
        w.write_string_field(2, @host)
        w.write_int32_field(3, @port, emit_default: true)
        w.write_string_field(4, @ticket)
        w.to_slice
      end

      def self.from_proto(bytes : Bytes) : UpstreamShuffleSource
        wid = ""
        host = ""
        port = 0
        ticket = ""
        r = Substrait::ProtoReader.new(bytes)
        r.each_field do |fn, wt|
          case fn
          when 1 then wid = r.read_string
          when 2 then host = r.read_string
          when 3 then port = r.read_int32
          when 4 then ticket = r.read_string
          else        r.skip(wt)
          end
        end
        new(wid, host, port, ticket)
      end
    end

    # Structured warning returned in `DistributedQueryResult#warnings` when a
    # partial worker failure or retryable leg timeout occurs under `allow_partial_results`.
    struct DistributedWarning
      getter code : String
      getter message : String
      getter worker_id : String?

      def initialize(@code : String, @message : String, @worker_id : String? = nil)
      end
    end

    # Result of `DistributedCoordinator#execute_distributed_query` carrying the
    # output `Schema`, owned `RecordBatch`es, any partial-failure `warnings`, and
    # the `DistributedPlan` that was executed.
    class DistributedQueryResult
      getter schema : Columnar::Schema
      getter batches : Array(Columnar::RecordBatch)
      getter warnings : Array(DistributedWarning)
      getter plan : DistributedPlan

      @released = Atomic(Bool).new(false)

      def initialize(
        @schema : Columnar::Schema,
        @batches : Array(Columnar::RecordBatch),
        @warnings : Array(DistributedWarning),
        @plan : DistributedPlan,
      )
      end

      def partial? : Bool
        !@warnings.empty?
      end

      def row_count : Int64
        @batches.sum(&.row_count).to_i64
      end

      def release : Nil
        return if @released.swap(true)
        @batches.each(&.release)
        @batches.clear
      end
    end

    # Protobuf-encoded payload for `DoAction("execute_stage")`.
    struct StageRequest
      getter stage_id : String
      getter sql : String?
      getter substrait_bytes : Bytes?
      getter num_partitions : Int32
      getter hash_key_columns : Array(Int32)
      getter stage_mode : StageMode
      getter upstream_sources : Array(UpstreamShuffleSource)
      getter partial_schema_bytes : Bytes?

      def initialize(
        @stage_id : String,
        @sql : String? = nil,
        @substrait_bytes : Bytes? = nil,
        @num_partitions : Int32 = 1,
        @hash_key_columns : Array(Int32) = [] of Int32,
        @stage_mode : StageMode = StageMode::Normal,
        @upstream_sources : Array(UpstreamShuffleSource) = [] of UpstreamShuffleSource,
        @partial_schema_bytes : Bytes? = nil,
      )
      end

      def to_proto : Bytes
        w = Substrait::ProtoWriter.new
        w.write_string_field(1, @stage_id)
        if s = @sql
          w.write_string_field_always(2, s)
        end
        if sb = @substrait_bytes
          w.write_bytes_field_always(3, sb)
        end
        w.write_int32_field(4, @num_partitions, emit_default: true)
        w.write_packed_int32_field(5, @hash_key_columns) unless @hash_key_columns.empty?
        w.write_int32_field(6, @stage_mode.value) unless @stage_mode.normal?
        @upstream_sources.each do |src|
          w.write_message_field(7, src.to_proto)
        end
        if ps = @partial_schema_bytes
          w.write_bytes_field_always(8, ps)
        end
        w.to_slice
      end

      def self.from_proto(bytes : Bytes) : StageRequest
        stage_id = ""
        sql : String? = nil
        substrait_bytes : Bytes? = nil
        num_partitions = 1
        hash_keys = [] of Int32
        mode = StageMode::Normal
        upstream = [] of UpstreamShuffleSource
        partial_sch : Bytes? = nil

        r = Substrait::ProtoReader.new(bytes)
        r.each_field do |fn, wt|
          case fn
          when 1 then stage_id = r.read_string
          when 2 then sql = r.read_string
          when 3 then substrait_bytes = r.read_bytes
          when 4 then num_partitions = r.read_int32
          when 5 then r.read_packed_int32(wt, hash_keys)
          when 6 then mode = StageMode.from_value?(r.read_int32) || StageMode::Normal
          when 7 then upstream << UpstreamShuffleSource.from_proto(r.read_bytes)
          when 8 then partial_sch = r.read_bytes
          else        r.skip(wt)
          end
        end

        new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: substrait_bytes,
          num_partitions: Math.max(1, num_partitions),
          hash_key_columns: hash_keys,
          stage_mode: mode,
          upstream_sources: upstream,
          partial_schema_bytes: partial_sch,
        )
      end
    end

    # Buffered shuffle output for a single executed stage on a worker node,
    # tracked with a monotonic timestamp for TTL auto-cleanup.
    private class ShuffleStage
      getter schema : Columnar::Schema
      getter partitions : Array(Array(Columnar::RecordBatch))
      getter created_at : Time::Instant
      property last_accessed : Time::Instant

      def initialize(
        @schema : Columnar::Schema,
        @partitions : Array(Array(Columnar::RecordBatch)),
        @created_at : Time::Instant = Time.instant,
      )
        @last_accessed = @created_at
      end

      def touch : Nil
        @last_accessed = Time.instant
      end

      def expired?(ttl : Time::Span, now : Time::Instant = Time.instant) : Bool
        (now - @last_accessed) >= ttl
      end

      def release : Nil
        @partitions.each do |part|
          part.each(&.release)
          part.clear
        end
      end
    end

    # Arrow Flight service running on each distributed worker node.
    #
    # Supports:
    # - `DoAction("execute_stage")`: runs SQL or Substrait Protobuf `LogicalPlan`
    #   in `StageMode::Normal`, `StageMode::PartialAggregate`, or
    #   `StageMode::FinalAggregate` (worker-to-worker hash shuffle via pooled
    #   `FlightClientPool`), optionally hash-repartitions output across
    #   `0...num_partitions`, stores shuffle partitions with TTL auto-cleanup,
    #   and returns the encoded output `Schema`.
    # - `DoAction("clear_stage")`: deterministically releases all shuffle batches
    #   for the given `stage_id`.
    # - `DoAction("health")`: returns `"ok"`.
    # - `DoGet("shuffle:<stage_id>:<partition_id>")`: streams stored shuffle
    #   partition batches (retaining references so worker ownership stays intact).
    # - `DoGet("sql:<sql>")` / `DoGet("substrait:<raw|base64>")`: executes a
    #   query directly and streams batches live.
    class FlightWorkerService
      include Flight::FlightService

      DEFAULT_STAGE_TTL = 5.minutes

      getter session : Session
      getter worker_id : String
      property location_uri : String
      getter stage_ttl : Time::Span
      getter client_pool : Flight::FlightClientPool

      @shuffle_mutex = Mutex.new
      @shuffle_stages = {} of String => ShuffleStage
      @ingested_tables = [] of MemoryTable
      @owns_pool : Bool

      def initialize(
        @session : Session,
        @worker_id : String = "worker-0",
        @location_uri : String = "grpc://127.0.0.1:8815",
        @stage_ttl : Time::Span = DEFAULT_STAGE_TTL,
        client_pool : Flight::FlightClientPool? = nil,
      )
        if cp = client_pool
          @client_pool = cp
          @owns_pool = false
        else
          @client_pool = Flight::FlightClientPool.new
          @owns_pool = true
        end
      end

      def get_flight_info(descriptor : Flight::FlightDescriptor) : Flight::FlightInfo
        plan, ticket_bytes = case descriptor.type
                             when .cmd?
                               raw = descriptor.cmd
                               if raw.size >= 10 && String.new(raw[0, 10]) == "substrait:"
                                 sub_plan = decode_substrait_payload(raw[10..])
                                 {sub_plan, raw}
                               else
                                 sql = String.new(raw)
                                 {@session.sql(sql).build, "sql:#{sql}".to_slice}
                               end
                             when .path?
                               tname = descriptor.path.join(".")
                               {@session.table(tname).build, "table:#{tname}".to_slice}
                             else
                               raise Error.new("FlightDescriptor must specify CMD or PATH")
                             end

        schema_bytes = Flight::WireCodec.encode_schema(plan.schema)
        ep = Flight::FlightEndpoint.new(
          Flight::Ticket.new(ticket_bytes),
          [Flight::Location.new(@location_uri)]
        )
        Flight::FlightInfo.new(schema_bytes, descriptor, [ep])
      end

      def list_flights(criteria : Flight::Criteria) : Array(Flight::FlightInfo)
        default_sch = @session.default_catalog.schema?(@session.default_schema_name)
        return [] of Flight::FlightInfo unless default_sch

        default_sch.table_names.sort!.map do |tname|
          get_flight_info(Flight::FlightDescriptor.for_path([tname]))
        end
      end

      def do_get(ticket : Flight::Ticket) : RecordBatchStream
        raw = ticket.ticket

        if has_prefix?(raw, "shuffle:")
          return stream_shuffle_partition(String.new(raw[8..]))
        elsif has_prefix?(raw, "substrait:")
          plan = decode_substrait_payload(raw[10..])
          return @session.execute_stream(plan)
        elsif has_prefix?(raw, "sql:")
          sql = String.new(raw[4..])
          return @session.execute_stream(@session.sql(sql))
        elsif has_prefix?(raw, "table:")
          tname = String.new(raw[6..])
          return @session.execute_stream(@session.table(tname))
        else
          return @session.execute_stream(@session.sql(String.new(raw)))
        end
      end

      def do_put(
        descriptor : Flight::FlightDescriptor,
        schema : Columnar::Schema,
        batches : Array(Columnar::RecordBatch),
      ) : Flight::PutResult
        table_name = descriptor.path.empty? ? "flight_put" : descriptor.path.join(".")
        total_rows = batches.sum(&.row_count).to_i64
        tbl = @session.register_batches(table_name, schema, batches)
        @shuffle_mutex.synchronize { @ingested_tables << tbl }
        Flight::PutResult.new("rows=#{total_rows}".to_slice)
      end

      def do_action(action : Flight::Action) : Array(Flight::ActionResult)
        case action.type
        when "health"
          [Flight::ActionResult.new("ok".to_slice)]
        when "execute_stage"
          execute_stage_action(action.body)
        when "clear_stage"
          clear_stage_action(String.new(action.body))
        else
          raise UnsupportedError.new("Unknown distributed worker action: #{action.type.inspect}")
        end
      end

      # Evicts and deterministically releases all shuffle stages that have
      # exceeded `stage_ttl`, preventing worker RAM leaks if a coordinator crashes.
      def reap_expired_stages : Int32
        expired = [] of ShuffleStage
        now = Time.instant
        @shuffle_mutex.synchronize do
          keys = [] of String
          @shuffle_stages.each do |k, st|
            keys << k if st.expired?(@stage_ttl, now)
          end
          keys.each do |k|
            if st = @shuffle_stages.delete(k)
              expired << st
            end
          end
        end
        expired.each(&.release)
        expired.size
      end

      # Returns the number of currently buffered shuffle stages (after reaping expired ones).
      def active_stage_count : Int32
        reap_expired_stages
        @shuffle_mutex.synchronize { @shuffle_stages.size }
      end

      # Deterministically releases all buffered shuffle batches, ingested tables, and pooled clients.
      def release_all : Nil
        @shuffle_mutex.synchronize do
          @shuffle_stages.each_value(&.release)
          @shuffle_stages.clear
          @ingested_tables.each(&.release)
          @ingested_tables.clear
        end
        @client_pool.close if @owns_pool
      end

      private def execute_stage_action(body : Bytes) : Array(Flight::ActionResult)
        reap_expired_stages
        req = StageRequest.from_proto(body)
        raise Error.new("execute_stage requires a non-empty stage_id") if req.stage_id.empty?

        plan = if sb = req.substrait_bytes
                 Substrait.from_bytes(sb, @session)
               elsif sql = req.sql
                 @session.sql(sql).build
               else
                 raise Error.new("execute_stage requires either sql or substrait_bytes")
               end

        num_parts = Math.max(1, req.num_partitions)
        buckets = Array(Array(Columnar::RecordBatch)).new(num_parts) { [] of Columnar::RecordBatch }
        pool = @session.memory_pool

        stream = execute_stage_stream(req, plan)
        out_schema = stream.schema
        rr = 0

        begin
          stream.each_batch do |batch|
            if batch.empty?
              batch.release
              next
            end

            if num_parts == 1
              buckets[0] << batch
            elsif !req.hash_key_columns.empty?
              begin
                hash_repartition_batch(batch, req.hash_key_columns, num_parts, buckets, pool)
              ensure
                batch.release
              end
            else
              buckets[rr % num_parts] << batch
              rr += 1
            end
          end
        rescue ex
          buckets.each { |part| part.each(&.release) }
          raise ex
        end

        stage = ShuffleStage.new(out_schema, buckets)
        @shuffle_mutex.synchronize do
          if old = @shuffle_stages.delete(req.stage_id)
            old.release
          end
          @shuffle_stages[req.stage_id] = stage
        end

        [Flight::ActionResult.new(Flight::WireCodec.encode_schema(out_schema))]
      end

      private def extract_aggregate_root(plan : LogicalPlan) : {Plan::Aggregate, Plan::Projection?}
        case plan
        when Plan::Aggregate
          {plan, nil}
        when Plan::Projection
          if plan.input.is_a?(Plan::Aggregate)
            {plan.input.as(Plan::Aggregate), plan}
          else
            raise Error.new("Expected Plan::Aggregate root, got Projection(#{plan.input.class})")
          end
        else
          raise Error.new("Expected Plan::Aggregate root, got #{plan.class}")
        end
      end

      private def execute_stage_stream(req : StageRequest, plan : LogicalPlan) : RecordBatchStream
        cancel = Flight::RequestContext.current.try(&.cancellation) || CancellationToken.new
        case req.stage_mode
        when StageMode::PartialAggregate
          agg, _ = extract_aggregate_root(plan)
          child_exec = @session.create_physical_plan(agg.input)
          if child_exec.output_partitions > 1
            child_exec = Physical::CoalescePartitionsExec.new(child_exec)
          end
          partial_exec = PartialAggregateBuilder.build_partial(agg, child_exec)
          ctx = TaskContext.new(
            @session.runtime_env,
            cancel,
            max_groups: @session.config.max_groups,
            query_timeout: @session.config.query_timeout,
            disk_manager: @session.runtime_env.disk_manager,
            spill_memory_budget: @session.config.spill_memory_budget || @session.runtime_env.spill_memory_budget,
          )
          partial_exec.execute(0, ctx)
        when StageMode::FinalAggregate
          agg, root_proj = extract_aggregate_root(plan)
          ps_bytes = req.partial_schema_bytes ||
                     raise Error.new("StageMode::FinalAggregate requires partial_schema_bytes")
          partial_schema = Flight::WireCodec.decode_schema(ps_bytes)
          sources = req.upstream_sources.map do |us|
            {WorkerEndpoint.new(us.worker_id, us.host, us.port), Flight::Ticket.new(us.ticket)}
          end
          fwd_headers = forward_auth_headers
          exchange = FlightExchangeExec.new(
            partial_schema,
            sources,
            client_pool: @client_pool,
            headers: fwd_headers,
          )
          final_exec : ExecutionPlan = PartialAggregateBuilder.build_final(agg, exchange)
          if rp = root_proj
            in_sch = final_exec.schema
            exprs = rp.exprs.map { |e| PhysicalExprCompiler.compile(e, in_sch) }
            final_exec = Physical::ProjectionExec.new(final_exec, exprs, rp.schema)
          end
          ctx = TaskContext.new(
            @session.runtime_env,
            cancel,
            max_groups: @session.config.max_groups,
            query_timeout: @session.config.query_timeout,
            disk_manager: @session.runtime_env.disk_manager,
            spill_memory_budget: @session.config.spill_memory_budget || @session.runtime_env.spill_memory_budget,
          )
          final_exec.execute(0, ctx)
        else
          @session.execute_stream(plan, cancel)
        end
      end

      private def forward_auth_headers : Hash(String, String)?
        req_ctx = Flight::RequestContext.current
        return nil unless req_ctx
        out = {} of String => String
        if auth = req_ctx.headers["authorization"]?
          out["authorization"] = auth
        end
        if tid = req_ctx.tenant_id
          out["x-tenant-id"] = tid
        end
        out.empty? ? nil : out
      end

      private def clear_stage_action(stage_id : String) : Array(Flight::ActionResult)
        removed = @shuffle_mutex.synchronize { @shuffle_stages.delete(stage_id) }
        removed.try(&.release)
        [Flight::ActionResult.new("cleared".to_slice)]
      end

      private def stream_shuffle_partition(spec : String) : RecordBatchStream
        reap_expired_stages
        sep = spec.rindex(':') || raise Error.new("Malformed shuffle ticket #{spec.inspect}; expected <stage_id>:<partition_id>")
        stage_id = spec[0...sep]
        part_id = spec[(sep + 1)..].to_i? || raise Error.new("Invalid shuffle partition id in #{spec.inspect}")

        schema, retained_batches = @shuffle_mutex.synchronize do
          stage = @shuffle_stages[stage_id]? || raise Error.new("Shuffle stage #{stage_id.inspect} not found on worker #{@worker_id}")
          stage.touch
          if part_id < 0 || part_id >= stage.partitions.size
            raise IndexOutOfBoundsError.new("Shuffle partition #{part_id} out of range 0...#{stage.partitions.size}")
          end
          snapshot = stage.partitions[part_id].map(&.retain)
          {stage.schema, snapshot}
        end

        ShufflePartitionStream.new(schema, retained_batches)
      end

      private def hash_repartition_batch(
        raw_batch : Columnar::RecordBatch,
        key_indices : Array(Int32),
        num_partitions : Int32,
        buckets : Array(Array(Columnar::RecordBatch)),
        pool : Columnar::MemoryPool,
      ) : Nil
        dense = raw_batch.filtered? ? Columnar::Kernels.compact(raw_batch, pool) : raw_batch.retain
        key_cols = Array(Columnar::ColumnArray).new(key_indices.size)

        begin
          key_indices.each do |col_idx|
            col = dense[col_idx]
            if col.is_a?(Columnar::ConstantArray)
              key_cols << Querious.materialize_if_constant(col, pool)
            else
              key_cols << col.retain
            end
          end

          encoded = Columnar::RowEncoder.encode(key_cols, dense.row_count, pool)
          begin
            row_buckets = Array(Array(UInt32)).new(num_partitions) { [] of UInt32 }
            dense.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Columnar::RowEncoder.hash_bytes(ptr, len)
              p = (h % num_partitions.to_u64).to_i32
              row_buckets[p] << r.to_u32
            end

            num_partitions.times do |p|
              rows = row_buckets[p]
              next if rows.empty?
              sel = Columnar::SelectionVector.from_indices(rows, pool: pool)
              begin
                out_cols = Array(Columnar::ColumnArray).new(dense.column_count)
                begin
                  dense.columns.each { |c| out_cols << Columnar::Kernels.take(c, sel, pool) }
                  out_ops = dense.ops.try { |o| Columnar::Kernels.take_primitive(o, sel, pool) }
                  buckets[p] << Columnar::RecordBatch.new(dense.schema, out_cols, rows.size, nil, out_ops)
                rescue ex
                  out_cols.each(&.release)
                  raise ex
                end
              ensure
                sel.release
              end
            end
          ensure
            encoded.release
          end
        ensure
          key_cols.each(&.release)
          dense.release
        end
      end

      private def decode_substrait_payload(payload : Bytes) : LogicalPlan
        begin
          Substrait.from_bytes(payload, @session)
        rescue raw_err : Error
          # Fallback: support base64-encoded Substrait ticket strings
          begin
            decoded = Base64.decode(String.new(payload))
            Substrait.from_bytes(decoded, @session)
          rescue
            raise raw_err
          end
        end
      end

      private def has_prefix?(bytes : Bytes, prefix : String) : Bool
        ps = prefix.to_slice
        return false if bytes.size < ps.size
        bytes[0, ps.size] == ps
      end

      # Streams retained shuffle batches and releases any unread batches on `#close`.
      private class ShufflePartitionStream < RecordBatchStream
        getter schema : Columnar::Schema

        @batches : Array(Columnar::RecordBatch)
        @index = 0
        @wm_sent = false
        @closed = false

        def initialize(@schema : Columnar::Schema, @batches : Array(Columnar::RecordBatch))
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed

          if @index < @batches.size
            batch = @batches[@index]
            @index += 1
            return batch
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
        end
      end
    end

    # Self-contained distributed worker node hosting a `FlightWorkerService`
    # over an Arrow Flight HTTP/2 gRPC `FlightServer`, with a background
    # shuffle-stage TTL reaper fiber.
    class FlightWorkerNode
      getter worker_id : String
      getter session : Session
      getter service : FlightWorkerService
      getter server : Flight::FlightServer
      getter role : Cluster::NodeRole
      getter reap_interval : Time::Span

      @reaper_running = Atomic(Bool).new(false)
      @reaper_stop = Channel(Nil).new(1)
      @reaper_done = Channel(Nil).new(1)

      def initialize(
        @worker_id : String,
        @session : Session = Session.new,
        host : String = "127.0.0.1",
        port : Int32 = 0,
        exec_ctx : Fiber::ExecutionContext? = nil,
        @role : Cluster::NodeRole = Cluster::NodeRole::All,
        stage_ttl : Time::Span = FlightWorkerService::DEFAULT_STAGE_TTL,
        @reap_interval : Time::Span = 30.seconds,
        tls_context : OpenSSL::SSL::Context::Server? = nil,
        auth_handler : Proc(Hash(String, String), Bool)? = nil,
        auth_context_handler : Proc(Hash(String, String), Flight::AuthContext?)? = nil,
      )
        ctx = exec_ctx || @session.runtime_env.execution_context
        @service = FlightWorkerService.new(@session, @worker_id, "grpc://#{host}:#{port}", stage_ttl: stage_ttl)
        @server = Flight::FlightServer.new(
          @service,
          host: host,
          port: port,
          pool: @session.memory_pool,
          exec_ctx: ctx,
          tls_context: tls_context,
          auth_handler: auth_handler,
          auth_context_handler: auth_context_handler,
        )
        @service.location_uri = @server.uri
      end

      def start : Nil
        @server.start
        start_reaper
      end

      def stop : Nil
        stop_reaper
        @server.stop
        @service.release_all
      end

      def host : String
        @server.host
      end

      def port : Int32
        @server.port
      end

      def endpoint : WorkerEndpoint
        WorkerEndpoint.new(@worker_id, @server.host, @server.port, @role)
      end

      private def start_reaper : Nil
        return if @reap_interval <= Time::Span::ZERO
        return if @reaper_running.swap(true)

        spawn(name: "shuffle-reaper-#{@worker_id}") do
          begin
            while @reaper_running.get
              select
              when @reaper_stop.receive?
                break
              when timeout(@reap_interval)
                break unless @reaper_running.get
                @service.reap_expired_stages
              end
            end
          ensure
            @reaper_running.set(false)
            @reaper_done.send(nil) rescue nil
          end
        end
      end

      private def stop_reaper : Nil
        was_running = @reaper_running.swap(false)
        @reaper_stop.close unless @reaper_stop.closed?
        if was_running
          select
          when @reaper_done.receive?
          when timeout(500.milliseconds)
          end
        end
      end
    end

    # Distributed physical `ExecutionPlan` operator that pulls partitions
    # concurrently from multiple remote `WorkerEndpoint`s over Arrow Flight in
    # parallel fibers (using pooled `FlightClientPool` when provided) and streams
    # merged `RecordBatch`es into downstream local operators (`HashAggregateExec`,
    # `SortExec`, `LimitExec`, etc.).
    class FlightExchangeExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter sources : Array({WorkerEndpoint, Flight::Ticket})
      getter projection : Array(Int32)?
      getter client_pool : Flight::FlightClientPool?
      getter headers : Hash(String, String)?
      getter max_retries : Int32
      getter? allow_partial_results : Bool

      @warnings : Array(DistributedWarning)?
      @warnings_mutex : Mutex?

      def initialize(
        full_schema : Columnar::Schema,
        @sources : Array({WorkerEndpoint, Flight::Ticket}),
        @projection : Array(Int32)? = nil,
        @client_pool : Flight::FlightClientPool? = nil,
        @headers : Hash(String, String)? = nil,
        @max_retries : Int32 = 0,
        @allow_partial_results : Bool = false,
        @warnings : Array(DistributedWarning)? = nil,
        @warnings_mutex : Mutex? = nil,
      )
        @schema = if proj = @projection
                    full_schema.project(proj)
                  else
                    full_schema
                  end
      end

      def self.for_ticket(
        schema : Columnar::Schema,
        endpoints : Array(WorkerEndpoint),
        ticket : Flight::Ticket,
        projection : Array(Int32)? = nil,
        client_pool : Flight::FlightClientPool? = nil,
        headers : Hash(String, String)? = nil,
        max_retries : Int32 = 0,
        allow_partial_results : Bool = false,
        warnings : Array(DistributedWarning)? = nil,
        warnings_mutex : Mutex? = nil,
      ) : FlightExchangeExec
        sources = endpoints.map { |ep| {ep, ticket} }
        new(
          schema,
          sources,
          projection,
          client_pool: client_pool,
          headers: headers,
          max_retries: max_retries,
          allow_partial_results: allow_partial_results,
          warnings: warnings,
          warnings_mutex: warnings_mutex,
        )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(1)
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("FlightExchangeExec only has 1 partition, got #{partition}") unless partition == 0
        return Physical::EmptyExec.new(@schema).execute(0, context) if @sources.empty?

        sources = @sources
        proj = @projection
        cpool = @client_pool
        hdrs = @headers
        retries = @max_retries
        allow_partial = @allow_partial_results
        warn_list = @warnings
        warn_mtx = @warnings_mutex

        ChannelBatchStream.spawn(@schema, context) do |sender|
          done = Channel({WorkerEndpoint, Exception?}).new(sources.size)
          pool = context.memory_pool

          sources.each do |endpoint, ticket|
            context.execution_context.spawn do
              err : Exception? = nil
              attempts = 0
              loop do
                attempts += 1
                err = nil
                local_client : Flight::FlightClient? = nil
                stream : RecordBatchStream? = nil
                sent_any = false
                begin
                  stream = if cp = cpool
                             cp.do_get(endpoint.host, endpoint.port, ticket, pool, headers: hdrs)
                           else
                             c = Flight::FlightClient.connect(endpoint.host, endpoint.port, headers: hdrs || {} of String => String)
                             local_client = c
                             c.do_get(ticket, pool)
                           end

                  stream.each_batch do |batch|
                    out_batch = if p = proj
                                  projected = batch.project(p)
                                  batch.release
                                  projected
                                else
                                  batch
                                end
                    sent_any = true
                    unless sender.send(out_batch)
                      break
                    end
                  end
                  break
                rescue ex
                  err = ex
                  break if sent_any || attempts > retries || context.cancelled?
                  sleep 10.milliseconds
                ensure
                  stream.try(&.close)
                  local_client.try(&.close)
                end
              end
              done.send({endpoint, err})
            end
          end

          first_error : Exception? = nil
          sources.size.times do
            ep, ex = done.receive
            if ex
              if allow_partial
                if wl = warn_list
                  w = DistributedWarning.new(
                    "worker_unavailable",
                    "Worker #{ep.worker_id} (#{ep.host}:#{ep.port}) failed: #{ex.message || ex.class.name}",
                    worker_id: ep.worker_id,
                  )
                  if mtx = warn_mtx
                    mtx.synchronize { wl << w }
                  else
                    wl << w
                  end
                end
              else
                first_error ||= ex
                context.cancel
              end
            end
          end

          raise first_error if first_error
          sender.send(Watermark::MAX)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        workers = @sources.map { |ep, _| ep.worker_id }.uniq.join(", ")
        parts = ["FlightExchangeExec: sources=#{@sources.size} workers=[#{workers}]"]
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Adapter exposing a distributed `FlightExchangeExec` as a `TableProvider`
    # so coordinator-side SQL plans (`merge_sql`) stream directly from remote
    # Flight workers into local `HashAggregateExec` / `SortExec` / `LimitExec`.
    class FlightExchangeTable
      include TableProvider

      getter schema : Columnar::Schema
      getter sources : Array({WorkerEndpoint, Flight::Ticket})
      getter client_pool : Flight::FlightClientPool?
      getter headers : Hash(String, String)?

      def initialize(
        @schema : Columnar::Schema,
        @sources : Array({WorkerEndpoint, Flight::Ticket}),
        @client_pool : Flight::FlightClientPool? = nil,
        @headers : Hash(String, String)? = nil,
      )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        exec : ExecutionPlan = FlightExchangeExec.new(
          @schema,
          @sources,
          projection,
          client_pool: @client_pool,
          headers: @headers,
        )
        if f = fetch
          exec = Physical::LimitExec.new(exec, 0_i64, f)
        end
        exec
      end
    end

    # Multi-stage distributed query coordinator integrated with `querious-cluster`
    # (`NodeRole::Ingester` hot fan-out + `NodeRole::QueryWorker` cold/reduce routing),
    # pooled `FlightClientPool`, automatic `DistributedPlanner`, worker-to-worker
    # hash shuffle, per-leg retry/timeout, and partial-failure warning metadata.
    class DistributedCoordinator
      getter endpoints : Array(WorkerEndpoint)
      getter cold_endpoints : Array(WorkerEndpoint)
      getter reduce_endpoints : Array(WorkerEndpoint)
      getter execution_context : Fiber::ExecutionContext
      getter membership : Cluster::ClusterMembership?
      getter client_pool : Flight::FlightClientPool
      getter leg_timeout : Time::Span
      getter max_retries : Int32
      getter? allow_partial_results : Bool
      getter planner : DistributedPlanner
      getter tenant_id : String?
      getter auth_token : String?
      getter headers : Hash(String, String)

      @stage_counter = Atomic(Int64).new(0_i64)
      @owns_pool : Bool
      @local_endpoint : WorkerEndpoint?

      def initialize(
        @endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
        client_pool : Flight::FlightClientPool? = nil,
        @leg_timeout : Time::Span = 30.seconds,
        @max_retries : Int32 = 1,
        @allow_partial_results : Bool = false,
        @planner : DistributedPlanner = DistributedPlanner.new,
        @tenant_id : String? = nil,
        @auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
        @membership : Cluster::ClusterMembership? = nil,
        @cold_endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @reduce_endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @local_endpoint : WorkerEndpoint? = nil,
      )
        @headers = headers.dup
        if cp = client_pool
          @client_pool = cp
          @owns_pool = false
        else
          @client_pool = Flight::FlightClientPool.new(
            auth_token: @auth_token,
            headers: build_headers,
            read_timeout: @leg_timeout,
            write_timeout: @leg_timeout,
          )
          @owns_pool = true
        end
      end

      # Creates a cluster-aware `DistributedCoordinator` backed by a live gossip
      # `Cluster::ClusterMembership`, routing hot scans to `NodeRole::Ingester`
      # peers and cold/reduce workloads to `NodeRole::QueryWorker` peers.
      def self.from_cluster(
        membership : Cluster::ClusterMembership,
        execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
        local_endpoint : WorkerEndpoint? = nil,
        client_pool : Flight::FlightClientPool? = nil,
        leg_timeout : Time::Span = 30.seconds,
        max_retries : Int32 = 1,
        allow_partial_results : Bool = false,
        planner : DistributedPlanner = DistributedPlanner.new,
        tenant_id : String? = nil,
        auth_token : String? = nil,
        headers : Hash(String, String) = {} of String => String,
      ) : DistributedCoordinator
        new(
          endpoints: [] of WorkerEndpoint,
          execution_context: execution_context,
          client_pool: client_pool,
          leg_timeout: leg_timeout,
          max_retries: max_retries,
          allow_partial_results: allow_partial_results,
          planner: planner,
          tenant_id: tenant_id,
          auth_token: auth_token,
          headers: headers,
          membership: membership,
          local_endpoint: local_endpoint,
        )
      end

      def close : Nil
        @client_pool.close if @owns_pool
      end

      def register_worker(endpoint : WorkerEndpoint) : Nil
        @endpoints << endpoint
      end

      def register_workers(endpoints : Enumerable(WorkerEndpoint)) : Nil
        endpoints.each { |ep| @endpoints << ep }
      end

      def register_cold_worker(endpoint : WorkerEndpoint) : Nil
        @cold_endpoints << endpoint
      end

      def register_reduce_worker(endpoint : WorkerEndpoint) : Nil
        @reduce_endpoints << endpoint
      end

      # Returns currently active hot scan workers (live `NodeRole::Ingester` peers
      # when cluster-backed, plus static `@endpoints`).
      def hot_workers : Array(WorkerEndpoint)
        if m = @membership
          list = m.live_peers_with_role(Cluster::NodeRole::Ingester).map { |p| WorkerEndpoint.from_peer(p) }
          if loc = @local_endpoint
            if !m.draining? && m.role.serves?(Cluster::NodeRole::Ingester) && !list.any? { |e| e.worker_id == loc.worker_id }
              list << loc
            end
          end
          list.concat(@endpoints) unless @endpoints.empty?
          list
        else
          @endpoints.dup
        end
      end

      # Returns currently active cold / query workers (`NodeRole::QueryWorker` peers
      # when cluster-backed, plus static `@cold_endpoints`).
      def query_workers : Array(WorkerEndpoint)
        if m = @membership
          list = m.live_peers_with_role(Cluster::NodeRole::QueryWorker).map { |p| WorkerEndpoint.from_peer(p) }
          if loc = @local_endpoint
            if !m.draining? && m.role.serves?(Cluster::NodeRole::QueryWorker) && !list.any? { |e| e.worker_id == loc.worker_id }
              list << loc
            end
          end
          list.concat(@cold_endpoints) unless @cold_endpoints.empty?
          list
        else
          @cold_endpoints.empty? ? @endpoints.dup : @cold_endpoints.dup
        end
      end

      # Pings every registered (or cluster-discovered) worker via `DoAction("health")`.
      def health_check : Hash(String, Bool)
        results = {} of String => Bool
        all_eps = (hot_workers + query_workers + @reduce_endpoints).uniq(&.worker_id)
        hdrs = build_headers
        all_eps.each do |ep|
          begin
            ok = @client_pool.with_client(ep.host, ep.port) do |client|
              res = client.do_action(Flight::Action.new("health"), headers: hdrs)
              !res.empty? && String.new(res[0].body) == "ok"
            end
            results[ep.worker_id] = ok
          rescue
            results[ep.worker_id] = false
          end
        end
        results
      end

      # Automatically plans and executes ANY SQL string or `LogicalPlan` as a
      # multi-stage distributed query:
      #
      # - Pushes filters, time-range/tenant predicates, and column projections
      #   down to leaf workers (never running `SELECT *`).
      # - Splits Aggregates into Stage 1 Partial Aggregate -> Stage 2 Final Merge
      #   Aggregate (either on coordinator or across hash-shuffled `reduce_workers`).
      # - Splits Sort+Limit (Top-N) into Stage 1 Local Top-N -> Stage 2 Global Merge-Sort + Limit.
      # - Splits Distinct into Stage 1 Local Distinct -> Stage 2 Global Distinct.
      # - Supports cluster-aware Hot/Cold routing (`include_cold: true` scans cold
      #   storage once on a `QueryWorker` or sharded across `cold_worker_count`
      #   `QueryWorker`s while fanning out hot scans only to live `Ingester`s!).
      # - Returns `DistributedQueryResult` with clean partial-failure `warnings`
      #   when `allow_partial_results: true`.
      def execute_distributed_query(
        query : String | LogicalPlan | LogicalPlanBuilder,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        session : Session? = nil,
        use_hash_shuffle : Bool = false,
        reduce_workers : Array(WorkerEndpoint)? = nil,
        include_cold : Bool = false,
        cold_worker_count : Int32 = 1,
        allow_partial_results : Bool = @allow_partial_results,
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
      ) : DistributedQueryResult
        target_workers = select_scan_workers(include_cold: include_cold, cold_worker_count: cold_worker_count)
        raise Error.new("DistributedCoordinator has no available worker endpoints") if target_workers.empty?

        leg_headers = build_headers(tenant_id: tenant_id, headers: headers)

        logical_plan : LogicalPlan = case query
                                     when LogicalPlan
                                       query
                                     when LogicalPlanBuilder
                                       query.build
                                     else
                                       plan_sess = session || build_schema_session(target_workers, pool, leg_headers)
                                       plan_sess.sql(query).build
                                     end

        dist_plan = @planner.plan(logical_plan)
        warnings = [] of DistributedWarning
        warnings_mutex = Mutex.new

        case dist_plan.stage_kind
        when DistributedStageKind::PartialFinalAggregate
          agg = dist_plan.aggregate_node.not_nil!
          reducers = resolve_reduce_workers(use_hash_shuffle, reduce_workers, agg)
          batches = execute_partial_final_aggregate(
            dist_plan,
            agg,
            target_workers,
            reducers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
          DistributedQueryResult.new(dist_plan.output_schema, batches, warnings, dist_plan)
        else
          # TopN, Distinct, or ScanOnly: push worker_plan via Substrait -> Exchange -> Coordinator post-plan
          batches = execute_substrait_stage_and_merge(
            dist_plan,
            target_workers,
            pool,
            leg_headers,
            allow_partial_results,
            warnings,
            warnings_mutex,
          )
          DistributedQueryResult.new(dist_plan.output_schema, batches, warnings, dist_plan)
        end
      end

      # Fans out a SQL query across all registered workers in parallel via
      # `FlightExchangeExec` and returns all collected `RecordBatch`es.
      def execute_distributed_sql(
        sql : String,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        hdrs = build_headers
        schema = probe_schema(workers.first, Flight::FlightDescriptor.for_command(sql), hdrs)
        exchange = FlightExchangeExec.for_ticket(
          schema,
          workers,
          Flight::Ticket.new("sql:#{sql}"),
          client_pool: @client_pool,
          headers: hdrs,
          max_retries: @max_retries,
        )
        collect_exchange(exchange, pool)
      end

      # Executes a 2-stage distributed aggregation:
      # 1. Pushes `worker_sql` concurrently to every worker via `DoAction("execute_stage")`.
      # 2. Streams partial shuffle results in parallel over Arrow Flight via
      #    `FlightExchangeExec` directly into a coordinator `Session` table `temp_table`.
      # 3. Executes `merge_sql` locally on the coordinator to produce the global result.
      # 4. Deterministically clears worker shuffle buffers via `DoAction("clear_stage")`.
      def execute_distributed_aggregate(
        worker_sql : String,
        merge_sql : String,
        temp_table : String,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        stage_id = next_stage_id
        req = StageRequest.new(stage_id: stage_id, sql: worker_sql, num_partitions: 1)
        hdrs = build_headers

        begin
          partial_schema, healthy = dispatch_stage(req, workers, hdrs, allow_partial: false)
          sources = healthy.map { |ep| {ep, Flight::Ticket.new("shuffle:#{stage_id}:0")} }
          coord_session = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
          coord_session.register_table(temp_table, FlightExchangeTable.new(partial_schema, sources, client_pool: @client_pool, headers: hdrs))
          coord_session.collect(coord_session.sql(merge_sql))
        ensure
          clear_stage_on_workers(stage_id, workers, hdrs)
        end
      end

      # Serializes `plan` to official Substrait Protobuf bytes via
      # `Querious::Substrait.to_bytes`, sends it to every worker over Arrow
      # Flight, and pulls results in parallel via `FlightExchangeExec`.
      def execute_substrait_on_workers(
        plan : LogicalPlan,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        hdrs = build_headers
        ticket = make_substrait_ticket(plan)
        exchange = FlightExchangeExec.for_ticket(
          plan.schema,
          workers,
          ticket,
          client_pool: @client_pool,
          headers: hdrs,
          max_retries: @max_retries,
        )
        collect_exchange(exchange, pool)
      end

      def execute_substrait_on_workers(
        builder : LogicalPlanBuilder,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        execute_substrait_on_workers(builder.build, pool)
      end

      # Executes a hash-repartitioned shuffle stage (from SQL or Substrait) on
      # all workers, pulls each shuffle partition `0...num_partitions` in
      # parallel via `FlightExchangeExec`, and cleans up worker shuffle buffers.
      def execute_shuffle_stage(
        num_partitions : Int32,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        sql : String? = nil,
        plan : LogicalPlan? = nil,
        hash_key_columns : Array(Int32) = [] of Int32,
      ) : Array(Array(Columnar::RecordBatch))
        workers = hot_workers
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if workers.empty?
        stage_id = next_stage_id
        sub_bytes = plan ? Substrait.to_bytes(plan) : nil
        req = StageRequest.new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: sub_bytes,
          num_partitions: num_partitions,
          hash_key_columns: hash_key_columns,
        )
        hdrs = build_headers

        results = Array(Array(Columnar::RecordBatch)).new(num_partitions) { [] of Columnar::RecordBatch }
        begin
          stage_schema, healthy = dispatch_stage(req, workers, hdrs, allow_partial: false)
          num_partitions.times do |part_id|
            sources = healthy.map { |ep| {ep, Flight::Ticket.new("shuffle:#{stage_id}:#{part_id}")} }
            exchange = FlightExchangeExec.new(
              stage_schema,
              sources,
              client_pool: @client_pool,
              headers: hdrs,
              max_retries: @max_retries,
            )
            results[part_id] = collect_exchange(exchange, pool)
          end
          results
        rescue ex
          results.each { |part| part.each(&.release) }
          raise ex
        ensure
          clear_stage_on_workers(stage_id, workers, hdrs)
        end
      end

      private def select_scan_workers(include_cold : Bool, cold_worker_count : Int32) : Array(WorkerEndpoint)
        hot = hot_workers
        return hot unless include_cold

        cold_candidates = if m = @membership
                            # Prefer dedicated QueryWorkers (not already in hot Ingesters) for cold scan;
                            # fall back to any QueryWorker if all nodes have NodeRole::All.
                            qws = query_workers
                            dedicated = qws.reject { |qw| hot.any? { |h| h.worker_id == qw.worker_id } }
                            dedicated.empty? ? qws : dedicated
                          else
                            @cold_endpoints
                          end

        chosen_cold = cold_candidates.first(Math.max(1, cold_worker_count))
        combined = hot.dup
        chosen_cold.each do |cw|
          combined << cw unless combined.any? { |e| e.worker_id == cw.worker_id }
        end
        combined
      end

      private def resolve_reduce_workers(
        use_hash_shuffle : Bool,
        explicit : Array(WorkerEndpoint)?,
        agg : Plan::Aggregate,
      ) : Array(WorkerEndpoint)?
        return nil unless use_hash_shuffle
        return nil if agg.group_exprs.empty?
        if exp = explicit
          return exp.empty? ? nil : exp
        end
        unless @reduce_endpoints.empty?
          return @reduce_endpoints
        end
        qws = query_workers
        qws.size >= 2 ? qws : nil
      end

      private def execute_partial_final_aggregate(
        dist_plan : DistributedPlan,
        agg : Plan::Aggregate,
        workers : Array(WorkerEndpoint),
        reducers : Array(WorkerEndpoint)?,
        pool : Columnar::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Mutex,
      ) : Array(Columnar::RecordBatch)
        stage1_id = next_stage_id
        sub_bytes = Substrait.to_bytes(dist_plan.worker_plan)
        num_parts = reducers ? reducers.size : 1
        hash_keys = reducers ? dist_plan.hash_key_columns : [] of Int32

        req1 = StageRequest.new(
          stage_id: stage1_id,
          substrait_bytes: sub_bytes,
          num_partitions: num_parts,
          hash_key_columns: hash_keys,
          stage_mode: StageMode::PartialAggregate,
        )

        stage2_id : String? = nil
        begin
          partial_schema, healthy_s1 = dispatch_stage(
            req1,
            workers,
            headers,
            allow_partial: allow_partial,
            warnings: warnings,
            warnings_mutex: warnings_mutex,
          )

          if healthy_s1.empty?
            # All workers failed under allow_partial_results -> return empty final aggregate result
            empty_exec = Physical::EmptyExec.new(agg.schema)
            return run_coordinator_post_plan(dist_plan, empty_exec, pool)
          end

          stage_output_exec : ExecutionPlan = if red = reducers
            # 3-stage Worker-to-Worker Hash Shuffle:
            # Each reduce worker r pulls shuffle partition r from ALL healthy Stage 1 workers
            # and executes HashAggregateExec(mode: Final) locally!
            s2_id = next_stage_id
            stage2_id = s2_id
            partial_sch_bytes = Flight::WireCodec.encode_schema(partial_schema)

            s2_done = Channel({WorkerEndpoint, Exception?}).new(red.size)
            red.each_with_index do |reducer_ep, part_id|
              upstream = healthy_s1.map do |w_ep|
                UpstreamShuffleSource.new(w_ep.worker_id, w_ep.host, w_ep.port, "shuffle:#{stage1_id}:#{part_id}")
              end
              req2 = StageRequest.new(
                stage_id: s2_id,
                substrait_bytes: sub_bytes,
                num_partitions: 1,
                stage_mode: StageMode::FinalAggregate,
                upstream_sources: upstream,
                partial_schema_bytes: partial_sch_bytes,
              )
              payload2 = req2.to_proto
              action2 = Flight::Action.new("execute_stage", payload2)

              @execution_context.spawn do
                err : Exception? = nil
                begin
                  execute_action_with_retry(reducer_ep, action2, headers)
                rescue ex
                  err = ex
                end
                s2_done.send({reducer_ep, err})
              end
            end

            healthy_s2 = [] of WorkerEndpoint
            first_s2_err : Exception? = nil
            red.size.times do
              ep, ex = s2_done.receive
              if ex
                if allow_partial
                  warnings_mutex.synchronize do
                    warnings << DistributedWarning.new(
                      "reducer_unavailable",
                      "Reduce worker #{ep.worker_id} failed: #{ex.message || ex.class.name}",
                      worker_id: ep.worker_id,
                    )
                  end
                else
                  first_s2_err ||= ex
                end
              else
                healthy_s2 << ep
              end
            end
            raise first_s2_err if first_s2_err

            s2_sources = healthy_s2.map { |ep| {ep, Flight::Ticket.new("shuffle:#{s2_id}:0")} }
            FlightExchangeExec.new(
              agg.schema,
              s2_sources,
              client_pool: @client_pool,
              headers: headers,
              max_retries: @max_retries,
              allow_partial_results: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
            )
          else
            # 2-stage Coordinator Final Merge Aggregate
            s1_sources = healthy_s1.map { |ep| {ep, Flight::Ticket.new("shuffle:#{stage1_id}:0")} }
            exchange = FlightExchangeExec.new(
              partial_schema,
              s1_sources,
              client_pool: @client_pool,
              headers: headers,
              max_retries: @max_retries,
              allow_partial_results: allow_partial,
              warnings: warnings,
              warnings_mutex: warnings_mutex,
            )
            PartialAggregateBuilder.build_final(agg, exchange)
          end

          run_coordinator_post_plan(dist_plan, stage_output_exec, pool)
        ensure
          clear_stage_on_workers(stage1_id, workers, headers)
          if (s2 = stage2_id) && (red = reducers)
            clear_stage_on_workers(s2, red, headers)
          end
        end
      end

      private def execute_substrait_stage_and_merge(
        dist_plan : DistributedPlan,
        workers : Array(WorkerEndpoint),
        pool : Columnar::MemoryPool,
        headers : Hash(String, String),
        allow_partial : Bool,
        warnings : Array(DistributedWarning),
        warnings_mutex : Mutex,
      ) : Array(Columnar::RecordBatch)
        ticket = make_substrait_ticket(dist_plan.worker_plan)
        exchange = FlightExchangeExec.for_ticket(
          dist_plan.worker_plan.schema,
          workers,
          ticket,
          client_pool: @client_pool,
          headers: headers,
          max_retries: @max_retries,
          allow_partial_results: allow_partial,
          warnings: warnings,
          warnings_mutex: warnings_mutex,
        )
        run_coordinator_post_plan(dist_plan, exchange, pool)
      end

      private def run_coordinator_post_plan(
        dist_plan : DistributedPlan,
        stage_input_exec : ExecutionPlan,
        pool : Columnar::MemoryPool,
      ) : Array(Columnar::RecordBatch)
        bound_plan = dist_plan.bind_coordinator_plan(stage_input_exec)
        runtime = RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context)
        coord_session = Session.new(runtime)
        phys = coord_session.planner.create_physical_plan(bound_plan, runtime, coord_session.config)
        phys = coord_session.physical_optimizer.optimize(phys, PhysicalOptimizerConfig.new(target_partitions: 1))
        if phys.output_partitions > 1
          phys = Physical::CoalescePartitionsExec.new(phys)
        end
        ctx = TaskContext.new(runtime, query_timeout: @leg_timeout)
        phys.execute(0, ctx).collect_batches
      end

      private def build_schema_session(
        workers : Array(WorkerEndpoint),
        pool : Columnar::MemoryPool,
        headers : Hash(String, String),
      ) : Session
        sess = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
        last_err : Exception? = nil
        workers.each do |ep|
          begin
            flights = @client_pool.with_client(ep.host, ep.port) do |client|
              client.list_flights(headers: headers)
            end
            flights.each do |fi|
              next if fi.descriptor.path.empty?
              tname = fi.descriptor.path.join(".")
              sch = Flight::WireCodec.decode_schema(fi.schema_bytes)
              sess.register_batches(tname, sch, [] of Columnar::RecordBatch)
            end
            return sess
          rescue ex
            last_err = ex
          end
        end
        raise last_err || Error.new("Could not discover table schemas from any distributed worker")
      end

      private def build_headers(
        tenant_id : String? = nil,
        headers : Hash(String, String)? = nil,
      ) : Hash(String, String)
        merged = {} of String => String
        @headers.each { |k, v| merged[k.downcase] = v }
        eff_tenant = tenant_id || @tenant_id
        merged["x-tenant-id"] = eff_tenant if eff_tenant
        if tok = @auth_token
          merged["authorization"] = tok.starts_with?("Bearer ") ? tok : "Bearer #{tok}"
        end
        if extra = headers
          extra.each { |k, v| merged[k.downcase] = v }
        end
        merged
      end

      private def make_substrait_ticket(plan : LogicalPlan) : Flight::Ticket
        substrait_bytes = Substrait.to_bytes(plan)
        ticket_io = IO::Memory.new(10 + substrait_bytes.size)
        ticket_io.write("substrait:".to_slice)
        ticket_io.write(substrait_bytes)
        Flight::Ticket.new(ticket_io.to_slice)
      end

      private def next_stage_id : String
        "stage-#{@stage_counter.add(1) + 1}"
      end

      private def probe_schema(
        endpoint : WorkerEndpoint,
        descriptor : Flight::FlightDescriptor,
        headers : Hash(String, String),
      ) : Columnar::Schema
        @client_pool.with_client(endpoint.host, endpoint.port) do |client|
          info = client.get_flight_info(descriptor, headers: headers)
          Flight::WireCodec.decode_schema(info.schema_bytes)
        end
      end

      private def execute_action_with_retry(
        ep : WorkerEndpoint,
        action : Flight::Action,
        headers : Hash(String, String),
      ) : Array(Flight::ActionResult)
        attempts = 0
        loop do
          attempts += 1
          begin
            return @client_pool.with_client(ep.host, ep.port) do |client|
              client.do_action(action, headers: headers)
            end
          rescue ex
            raise ex if attempts > @max_retries
            sleep 10.milliseconds
          end
        end
      end

      private def dispatch_stage(
        req : StageRequest,
        workers : Array(WorkerEndpoint),
        headers : Hash(String, String),
        allow_partial : Bool = false,
        warnings : Array(DistributedWarning)? = nil,
        warnings_mutex : Mutex? = nil,
      ) : {Columnar::Schema, Array(WorkerEndpoint)}
        payload = req.to_proto
        action = Flight::Action.new("execute_stage", payload)
        done = Channel({WorkerEndpoint, Columnar::Schema?, Exception?}).new(workers.size)

        workers.each do |ep|
          @execution_context.spawn do
            schema : Columnar::Schema? = nil
            err : Exception? = nil
            begin
              res = execute_action_with_retry(ep, action, headers)
              raise Error.new("Worker #{ep.worker_id} returned no schema from execute_stage") if res.empty?
              schema = Flight::WireCodec.decode_schema(res[0].body)
            rescue ex
              err = ex
            end
            done.send({ep, schema, err})
          end
        end

        stage_schema : Columnar::Schema? = nil
        first_error : Exception? = nil
        healthy = [] of WorkerEndpoint
        workers.size.times do
          ep, sch, ex = done.receive
          if ex
            if allow_partial
              if wl = warnings
                w = DistributedWarning.new(
                  "worker_unavailable",
                  "Worker #{ep.worker_id} (#{ep.host}:#{ep.port}) stage failed: #{ex.message || ex.class.name}",
                  worker_id: ep.worker_id,
                )
                if mtx = warnings_mutex
                  mtx.synchronize { wl << w }
                else
                  wl << w
                end
              end
            else
              first_error ||= ex
            end
          else
            stage_schema ||= sch
            healthy << ep
          end
        end

        raise first_error if first_error
        if s = stage_schema
          {s, healthy}
        elsif allow_partial
          {Columnar::Schema.new([] of Columnar::Field), healthy}
        else
          raise Error.new("No worker returned a schema for stage #{req.stage_id}")
        end
      end

      private def clear_stage_on_workers(
        stage_id : String,
        workers : Array(WorkerEndpoint),
        headers : Hash(String, String),
      ) : Nil
        action = Flight::Action.new("clear_stage", stage_id.to_slice)
        done = Channel(Nil).new(workers.size)

        workers.each do |ep|
          @execution_context.spawn do
            begin
              @client_pool.with_client(ep.host, ep.port) do |client|
                client.do_action(action, headers: headers)
              end
            rescue
              # Best-effort cleanup; TTL reaper guarantees bounded worker RAM on failures
            ensure
              done.send(nil)
            end
          end
        end

        workers.size.times { done.receive }
      end

      private def collect_exchange(exchange : FlightExchangeExec, pool : Columnar::MemoryPool) : Array(Columnar::RecordBatch)
        ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
        exchange.execute(0, ctx).collect_batches
      end
    end
  end
end
