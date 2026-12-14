require "base64"
require "querious-flight"
require "querious-substrait"
require "querious-engine"

module Querious
  # Mini-Ballista distributed query execution engine layered over Querious's
  # Apache Arrow Flight HTTP/2 gRPC transport (`Querious::Flight`) and
  # Substrait Protobuf plan serialization (`Querious::Substrait`).
  module Distributed
    # Network address and identity of a remote distributed worker node.
    struct WorkerEndpoint
      getter worker_id : String
      getter host : String
      getter port : Int32

      def initialize(@worker_id : String, @host : String, @port : Int32)
      end

      def uri : String
        "grpc://#{@host}:#{@port}"
      end

      def to_s(io : IO) : Nil
        io << @worker_id << '@' << @host << ':' << @port
      end
    end

    # Protobuf-encoded payload for `DoAction("execute_stage")`.
    struct StageRequest
      getter stage_id : String
      getter sql : String?
      getter substrait_bytes : Bytes?
      getter num_partitions : Int32
      getter hash_key_columns : Array(Int32)

      def initialize(
        @stage_id : String,
        @sql : String? = nil,
        @substrait_bytes : Bytes? = nil,
        @num_partitions : Int32 = 1,
        @hash_key_columns : Array(Int32) = [] of Int32,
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
        w.to_slice
      end

      def self.from_proto(bytes : Bytes) : StageRequest
        stage_id = ""
        sql : String? = nil
        substrait_bytes : Bytes? = nil
        num_partitions = 1
        hash_keys = [] of Int32

        r = Substrait::ProtoReader.new(bytes)
        r.each_field do |fn, wt|
          case fn
          when 1 then stage_id = r.read_string
          when 2 then sql = r.read_string
          when 3 then substrait_bytes = r.read_bytes
          when 4 then num_partitions = r.read_int32
          when 5 then r.read_packed_int32(wt, hash_keys)
          else        r.skip(wt)
          end
        end

        new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: substrait_bytes,
          num_partitions: Math.max(1, num_partitions),
          hash_key_columns: hash_keys,
        )
      end
    end

    # Buffered shuffle output for a single executed stage on a worker node.
    private class ShuffleStage
      getter schema : Columnar::Schema
      getter partitions : Array(Array(Columnar::RecordBatch))

      def initialize(@schema : Columnar::Schema, @partitions : Array(Array(Columnar::RecordBatch)))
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
    #   locally, optionally hash-repartitions output across `0...num_partitions`,
    #   stores shuffle partitions in a thread-safe stage buffer, and returns the
    #   encoded output `Schema`.
    # - `DoAction("clear_stage")`: deterministically releases all shuffle batches
    #   for the given `stage_id`.
    # - `DoAction("health")`: returns `"ok"`.
    # - `DoGet("shuffle:<stage_id>:<partition_id>")`: streams stored shuffle
    #   partition batches (retaining references so worker ownership stays intact).
    # - `DoGet("sql:<sql>")` / `DoGet("substrait:<raw|base64>")`: executes a
    #   query directly and streams batches live.
    class FlightWorkerService
      include Flight::FlightService

      getter session : Session
      getter worker_id : String
      property location_uri : String

      @shuffle_mutex = Mutex.new
      @shuffle_stages = {} of String => ShuffleStage
      @ingested_tables = [] of MemoryTable

      def initialize(
        @session : Session,
        @worker_id : String = "worker-0",
        @location_uri : String = "grpc://127.0.0.1:8815",
      )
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

      # Returns the number of currently buffered shuffle stages.
      def active_stage_count : Int32
        @shuffle_mutex.synchronize { @shuffle_stages.size }
      end

      # Deterministically releases all buffered shuffle batches and ingested tables.
      def release_all : Nil
        @shuffle_mutex.synchronize do
          @shuffle_stages.each_value(&.release)
          @shuffle_stages.clear
          @ingested_tables.each(&.release)
          @ingested_tables.clear
        end
      end

      private def execute_stage_action(body : Bytes) : Array(Flight::ActionResult)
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

        stream = @session.execute_stream(plan)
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

      private def clear_stage_action(stage_id : String) : Array(Flight::ActionResult)
        removed = @shuffle_mutex.synchronize { @shuffle_stages.delete(stage_id) }
        removed.try(&.release)
        [Flight::ActionResult.new("cleared".to_slice)]
      end

      private def stream_shuffle_partition(spec : String) : RecordBatchStream
        sep = spec.rindex(':') || raise Error.new("Malformed shuffle ticket #{spec.inspect}; expected <stage_id>:<partition_id>")
        stage_id = spec[0...sep]
        part_id = spec[(sep + 1)..].to_i? || raise Error.new("Invalid shuffle partition id in #{spec.inspect}")

        schema, retained_batches = @shuffle_mutex.synchronize do
          stage = @shuffle_stages[stage_id]? || raise Error.new("Shuffle stage #{stage_id.inspect} not found on worker #{@worker_id}")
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
    # over an Arrow Flight HTTP/2 gRPC `FlightServer`.
    class FlightWorkerNode
      getter worker_id : String
      getter session : Session
      getter service : FlightWorkerService
      getter server : Flight::FlightServer

      def initialize(
        @worker_id : String,
        @session : Session = Session.new,
        host : String = "127.0.0.1",
        port : Int32 = 0,
        exec_ctx : Fiber::ExecutionContext? = nil,
      )
        ctx = exec_ctx || @session.runtime_env.execution_context
        @service = FlightWorkerService.new(@session, @worker_id, "grpc://#{host}:#{port}")
        @server = Flight::FlightServer.new(
          @service,
          host: host,
          port: port,
          pool: @session.memory_pool,
          exec_ctx: ctx,
        )
        @service.location_uri = @server.uri
      end

      def start : Nil
        @server.start
      end

      def stop : Nil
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
        WorkerEndpoint.new(@worker_id, @server.host, @server.port)
      end
    end

    # Distributed physical `ExecutionPlan` operator that pulls partitions
    # concurrently from multiple remote `WorkerEndpoint`s over Arrow Flight in
    # parallel fibers and streams merged `RecordBatch`es into downstream local
    # operators (`HashAggregateExec`, `SortExec`, `LimitExec`, etc.).
    class FlightExchangeExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter sources : Array({WorkerEndpoint, Flight::Ticket})
      getter projection : Array(Int32)?

      def initialize(
        full_schema : Columnar::Schema,
        @sources : Array({WorkerEndpoint, Flight::Ticket}),
        @projection : Array(Int32)? = nil,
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
      ) : FlightExchangeExec
        sources = endpoints.map { |ep| {ep, ticket} }
        new(schema, sources, projection)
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

        ChannelBatchStream.spawn(@schema, context) do |sender|
          done = Channel(Exception?).new(sources.size)
          pool = context.memory_pool

          sources.each do |endpoint, ticket|
            context.execution_context.spawn do
              err : Exception? = nil
              client : Flight::FlightClient? = nil
              begin
                client = Flight::FlightClient.connect(endpoint.host, endpoint.port)
                stream = client.do_get(ticket, pool)
                begin
                  stream.each_batch do |batch|
                    out_batch = if p = proj
                                  projected = batch.project(p)
                                  batch.release
                                  projected
                                else
                                  batch
                                end
                    unless sender.send(out_batch)
                      break
                    end
                  end
                ensure
                  stream.close
                end
              rescue ex
                err = ex
              ensure
                client.try(&.close)
                done.send(err)
              end
            end
          end

          first_error : Exception? = nil
          sources.size.times do
            if ex = done.receive
              first_error ||= ex
              context.cancel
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

      def initialize(
        @schema : Columnar::Schema,
        @sources : Array({WorkerEndpoint, Flight::Ticket}),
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
        exec : ExecutionPlan = FlightExchangeExec.new(@schema, @sources, projection)
        if f = fetch
          exec = Physical::LimitExec.new(exec, 0_i64, f)
        end
        exec
      end
    end

    # Mini-Ballista distributed query coordinator that schedules stages across
    # registered `WorkerEndpoint`s and pulls results in parallel via Arrow Flight.
    class DistributedCoordinator
      getter endpoints : Array(WorkerEndpoint)
      getter execution_context : Fiber::ExecutionContext

      @stage_counter = Atomic(Int64).new(0_i64)

      def initialize(
        @endpoints : Array(WorkerEndpoint) = [] of WorkerEndpoint,
        @execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
      )
      end

      def register_worker(endpoint : WorkerEndpoint) : Nil
        @endpoints << endpoint
      end

      def register_workers(endpoints : Enumerable(WorkerEndpoint)) : Nil
        endpoints.each { |ep| @endpoints << ep }
      end

      # Pings every registered worker via `DoAction("health")`.
      def health_check : Hash(String, Bool)
        results = {} of String => Bool
        @endpoints.each do |ep|
          client = Flight::FlightClient.connect(ep.host, ep.port)
          begin
            res = client.do_action(Flight::Action.new("health"))
            results[ep.worker_id] = !res.empty? && String.new(res[0].body) == "ok"
          rescue
            results[ep.worker_id] = false
          ensure
            client.close
          end
        end
        results
      end

      # Fans out a SQL query across all registered workers in parallel via
      # `FlightExchangeExec` and returns all collected `RecordBatch`es.
      def execute_distributed_sql(
        sql : String,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        ensure_workers!
        schema = probe_schema(@endpoints.first, Flight::FlightDescriptor.for_command(sql))
        exchange = FlightExchangeExec.for_ticket(schema, @endpoints, Flight::Ticket.new("sql:#{sql}"))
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
        ensure_workers!
        stage_id = next_stage_id
        req = StageRequest.new(stage_id: stage_id, sql: worker_sql, num_partitions: 1)

        begin
          partial_schema = dispatch_stage(req)
          sources = @endpoints.map { |ep| {ep, Flight::Ticket.new("shuffle:#{stage_id}:0")} }
          coord_session = Session.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
          coord_session.register_table(temp_table, FlightExchangeTable.new(partial_schema, sources))
          coord_session.collect(coord_session.sql(merge_sql))
        ensure
          clear_stage_on_workers(stage_id)
        end
      end

      # Serializes `plan` to official Substrait Protobuf bytes via
      # `Querious::Substrait.to_bytes`, sends it to every worker over Arrow
      # Flight, and pulls results in parallel via `FlightExchangeExec`.
      def execute_substrait_on_workers(
        plan : LogicalPlan,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Array(Columnar::RecordBatch)
        ensure_workers!
        substrait_bytes = Substrait.to_bytes(plan)
        ticket_io = IO::Memory.new(10 + substrait_bytes.size)
        ticket_io.write("substrait:".to_slice)
        ticket_io.write(substrait_bytes)
        ticket = Flight::Ticket.new(ticket_io.to_slice)

        exchange = FlightExchangeExec.for_ticket(plan.schema, @endpoints, ticket)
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
      # parallel via `FlightExchangeExec`, yields `{schema, partition_batches}`
      # or returns per-partition batches, and cleans up worker shuffle buffers.
      def execute_shuffle_stage(
        num_partitions : Int32,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        sql : String? = nil,
        plan : LogicalPlan? = nil,
        hash_key_columns : Array(Int32) = [] of Int32,
      ) : Array(Array(Columnar::RecordBatch))
        ensure_workers!
        stage_id = next_stage_id
        sub_bytes = plan ? Substrait.to_bytes(plan) : nil
        req = StageRequest.new(
          stage_id: stage_id,
          sql: sql,
          substrait_bytes: sub_bytes,
          num_partitions: num_partitions,
          hash_key_columns: hash_key_columns,
        )

        results = Array(Array(Columnar::RecordBatch)).new(num_partitions) { [] of Columnar::RecordBatch }
        begin
          stage_schema = dispatch_stage(req)
          num_partitions.times do |part_id|
            sources = @endpoints.map { |ep| {ep, Flight::Ticket.new("shuffle:#{stage_id}:#{part_id}")} }
            exchange = FlightExchangeExec.new(stage_schema, sources)
            results[part_id] = collect_exchange(exchange, pool)
          end
          results
        rescue ex
          results.each { |part| part.each(&.release) }
          raise ex
        ensure
          clear_stage_on_workers(stage_id)
        end
      end

      private def ensure_workers! : Nil
        raise Error.new("DistributedCoordinator has no registered worker endpoints") if @endpoints.empty?
      end

      private def next_stage_id : String
        "stage-#{@stage_counter.add(1) + 1}"
      end

      private def probe_schema(endpoint : WorkerEndpoint, descriptor : Flight::FlightDescriptor) : Columnar::Schema
        client = Flight::FlightClient.connect(endpoint.host, endpoint.port)
        begin
          info = client.get_flight_info(descriptor)
          Flight::WireCodec.decode_schema(info.schema_bytes)
        ensure
          client.close
        end
      end

      private def dispatch_stage(req : StageRequest) : Columnar::Schema
        payload = req.to_proto
        action = Flight::Action.new("execute_stage", payload)
        done = Channel({Columnar::Schema?, Exception?}).new(@endpoints.size)

        @endpoints.each do |ep|
          @execution_context.spawn do
            client : Flight::FlightClient? = nil
            schema : Columnar::Schema? = nil
            err : Exception? = nil
            begin
              client = Flight::FlightClient.connect(ep.host, ep.port)
              res = client.do_action(action)
              raise Error.new("Worker #{ep.worker_id} returned no schema from execute_stage") if res.empty?
              schema = Flight::WireCodec.decode_schema(res[0].body)
            rescue ex
              err = ex
            ensure
              client.try(&.close)
              done.send({schema, err})
            end
          end
        end

        out_schema : Columnar::Schema? = nil
        first_error : Exception? = nil
        @endpoints.size.times do
          sch, ex = done.receive
          out_schema ||= sch
          first_error ||= ex
        end

        raise first_error if first_error
        out_schema || raise Error.new("No schema returned by workers for stage #{req.stage_id}")
      end

      private def clear_stage_on_workers(stage_id : String) : Nil
        action = Flight::Action.new("clear_stage", stage_id.to_slice)
        done = Channel(Nil).new(@endpoints.size)

        @endpoints.each do |ep|
          @execution_context.spawn do
            client : Flight::FlightClient? = nil
            begin
              client = Flight::FlightClient.connect(ep.host, ep.port)
              client.do_action(action)
            rescue
              # Best-effort cleanup across remaining workers
            ensure
              client.try(&.close)
              done.send(nil)
            end
          end
        end

        @endpoints.size.times { done.receive }
      end

      private def collect_exchange(
        exchange : FlightExchangeExec,
        pool : Columnar::MemoryPool,
      ) : Array(Columnar::RecordBatch)
        ctx = TaskContext.new(RuntimeEnv.new(memory_pool: pool, execution_context: @execution_context))
        exchange.execute(0, ctx).collect_batches
      end
    end
  end
end
