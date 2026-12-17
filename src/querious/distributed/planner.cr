require "querious-engine"
require "querious-substrait"

module Querious
  module Distributed
    # Classification of the multi-stage execution strategy chosen by `DistributedPlanner`.
    enum DistributedStageKind
      ScanOnly
      PartialFinalAggregate
      TopN
      Distinct
    end

    # Builds matching Stage-1 `AggregateMode::Partial` and Stage-2
    # `AggregateMode::Final` `HashAggregateExec` operators from any `Plan::Aggregate`
    # using `querious-engine`'s vectorized mergeable accumulators (`COUNT`, `SUM`,
    # `MIN`, `MAX`, `AVG`, `STDDEV_*`, `VARIANCE_*`, `APPROX_COUNT_DISTINCT` HLL,
    # `APPROX_PERCENTILE` TDigest, `COUNT(DISTINCT)`, `STRING_AGG`, `ARRAY_AGG`).
    module PartialAggregateBuilder
      extend self

      def supports_partial_merge?(agg : Plan::Aggregate) : Bool
        return false unless agg.window.nil? && agg.emit_mode.final? && agg.boundedness.bounded?
        agg.aggr_exprs.all? do |expr|
          unwrapped = expr.is_a?(AliasExpr) ? expr.expr : expr
          unwrapped.is_a?(AggregateExpr) && AccumulatorFactory.supports_partial_merge?(unwrapped.func)
        end
      end

      def partial_schema_for(agg : Plan::Aggregate) : Columnar::Schema
        in_schema = agg.input.schema
        partial_fields = [] of Columnar::Field

        agg.group_exprs.each_with_index do |_, idx|
          partial_fields << agg.schema[idx]
        end

        agg.aggr_exprs.each_with_index do |a, a_idx|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_dt = unwrapped.expr.try(&.data_type(in_schema))
          AccumulatorFactory.state_types(unwrapped.func, arg_dt).each_with_index do |st_dt, s_idx|
            partial_fields << Columnar::Field.new("__state_#{a_idx}_#{s_idx}", st_dt, nullable: true)
          end
        end

        Columnar::Schema.new(partial_fields)
      end

      def build_partial(agg : Plan::Aggregate, child_exec : ExecutionPlan) : Physical::HashAggregateExec
        in_schema = child_exec.schema
        group_exprs = Array(PhysicalExpr).new(agg.group_exprs.size)
        agg.group_exprs.each do |g|
          group_exprs << PhysicalExprCompiler.compile(g, in_schema)
        end

        aggr_specs = Array(Physical::PhysicalAggregateSpec).new(agg.aggr_exprs.size)
        agg.aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_phys = unwrapped.expr.try { |e| PhysicalExprCompiler.compile(e, in_schema) }
          aggr_specs << Physical::PhysicalAggregateSpec.new(
            unwrapped.func,
            arg_phys,
            a.output_name,
            quantile: unwrapped.quantile,
            delimiter: unwrapped.delimiter,
          )
        end

        partial_schema = partial_schema_for(agg)
        Physical::HashAggregateExec.new(
          child_exec,
          group_exprs,
          aggr_specs,
          partial_schema,
          nil,
          Physical::AggregateMode::Partial,
        )
      end

      def build_final(agg : Plan::Aggregate, partial_input_exec : ExecutionPlan) : Physical::HashAggregateExec
        in_schema = agg.input.schema
        final_groups = Array(PhysicalExpr).new(agg.group_exprs.size) do |idx|
          f = agg.schema[idx]
          PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?).as(PhysicalExpr)
        end

        col_cursor = agg.group_exprs.size
        final_specs = Array(Physical::PhysicalAggregateSpec).new(agg.aggr_exprs.size)
        agg.aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
          arg_dt = unwrapped.expr.try(&.data_type(in_schema))
          st_types = AccumulatorFactory.state_types(unwrapped.func, arg_dt)
          st_indices = Array(Int32).new(st_types.size) do |k|
            col_cursor + k
          end
          col_cursor += st_types.size

          final_specs << Physical::PhysicalAggregateSpec.new(
            unwrapped.func,
            nil,
            a.output_name,
            arg_type: arg_dt,
            state_indices: st_indices,
            quantile: unwrapped.quantile,
            delimiter: unwrapped.delimiter,
          )
        end

        Physical::HashAggregateExec.new(
          partial_input_exec,
          final_groups,
          final_specs,
          agg.schema,
          nil,
          Physical::AggregateMode::Final,
        )
      end
    end

    # Placeholder `TableProvider` inserted at the boundary of a coordinator
    # post-exchange `LogicalPlan` before binding a live `ExecutionPlan`.
    class PlaceholderStageTable
      include TableProvider

      getter schema : Columnar::Schema

      def initialize(@schema : Columnar::Schema)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        raise Error.new("PlaceholderStageTable must be bound to an ExecutionPlan before execution")
      end
    end

    # `TableProvider` wrapping a pre-built `ExecutionPlan` (e.g. `FlightExchangeExec`
    # or `HashAggregateExec(mode: Final)`) so coordinator post-merge operators
    # (`Filter`/HAVING, `Projection`, `Window`, `Sort`, `Limit`, `Distinct`) execute
    # directly via `PhysicalPlanner`.
    class BoundExecutionTable
      include TableProvider

      getter schema : Columnar::Schema
      getter exec : ExecutionPlan

      def initialize(@exec : ExecutionPlan)
        @schema = @exec.schema
      end

      def boundedness : Boundedness
        @exec.boundedness
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        current : ExecutionPlan = @exec

        unless filters.empty?
          if combined = LogicalExpr.combine_conjuncts(filters)
            pred = PhysicalExprCompiler.compile(combined, current.schema)
            current = Physical::FilterExec.new(current, pred)
          end
        end

        if proj = projection
          in_sch = current.schema
          exprs = Array(PhysicalExpr).new(proj.size) do |i|
            idx = proj[i]
            f = in_sch[idx]
            PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?).as(PhysicalExpr)
          end
          current = Physical::ProjectionExec.new(current, exprs, in_sch.project(proj))
        end

        if f = fetch
          current = Physical::LimitExec.new(current, 0_i64, f)
        end

        current
      end
    end

    # Multi-stage distributed execution plan produced by `DistributedPlanner`.
    class DistributedPlan
      STAGE_PLACEHOLDER_NAME = "__distributed_stage"

      getter original_plan : LogicalPlan
      getter optimized_plan : LogicalPlan
      getter stage_kind : DistributedStageKind
      getter worker_plan : LogicalPlan
      getter coordinator_post_plan : LogicalPlan
      getter aggregate_node : Plan::Aggregate?
      getter hash_key_columns : Array(Int32)
      getter pushed_filters : Array(LogicalExpr)
      getter pushed_projections : Hash(String, Array(Int32)?)

      def initialize(
        @original_plan : LogicalPlan,
        @optimized_plan : LogicalPlan,
        @stage_kind : DistributedStageKind,
        @worker_plan : LogicalPlan,
        @coordinator_post_plan : LogicalPlan,
        @aggregate_node : Plan::Aggregate? = nil,
        @hash_key_columns : Array(Int32) = [] of Int32,
        @pushed_filters : Array(LogicalExpr) = [] of LogicalExpr,
        @pushed_projections : Hash(String, Array(Int32)?) = {} of String => Array(Int32)?,
      )
      end

      def output_schema : Columnar::Schema
        @optimized_plan.schema
      end

      # Replaces the placeholder stage scan inside `coordinator_post_plan` with
      # `BoundExecutionTable.new(stage_input_exec)`.
      def bind_coordinator_plan(stage_input_exec : ExecutionPlan) : LogicalPlan
        bound_provider = BoundExecutionTable.new(stage_input_exec)
        replace_placeholder(@coordinator_post_plan, bound_provider)
      end

      def explain : String
        String.build do |io|
          io << "DistributedPlan(kind=" << @stage_kind
          unless @hash_key_columns.empty?
            io << ", hash_keys=" << @hash_key_columns
          end
          io << ")\n"
          io << "  Stage 1 (Worker):\n"
          @worker_plan.describe(io, 2)
          io << "  Stage 2 (Coordinator/Merge):\n"
          @coordinator_post_plan.describe(io, 2)
        end
      end

      private def replace_placeholder(node : LogicalPlan, bound : BoundExecutionTable) : LogicalPlan
        if node.is_a?(Plan::TableScan) && node.table_name == STAGE_PLACEHOLDER_NAME
          return Plan::TableScan.new(STAGE_PLACEHOLDER_NAME, bound, node.projection, node.filters, node.fetch)
        end
        kids = node.children
        return node if kids.empty?
        new_kids = kids.map { |c| replace_placeholder(c, bound) }
        node.with_new_children(new_kids)
      end
    end

    # Automatic multi-stage distributed query planner that decomposes ANY
    # `LogicalPlan` (or SQL query) into a pushdown worker stage + coordinator/
    # reduce merge DAG:
    #
    # - Always runs `LogicalOptimizer` first so filters (time-range, tenant,
    #   scalar predicates) and column projections are pushed into leaf
    #   `TableScan`s (never running `SELECT *`).
    # - Splits `Plan::Aggregate` into Stage 1 `Partial` aggregate on workers +
    #   Stage 2 `Final` merge aggregate on coordinator (or hash-shuffled reduce workers).
    # - Splits `Limit + Sort` (Top-N) into Stage 1 local Top-N on workers +
    #   Stage 2 global merge-sort + limit on coordinator.
    # - Splits `Distinct` into Stage 1 local Distinct on workers + Stage 2 global Distinct.
    # - Pushes `Filter`, `Projection`, and bounded `Limit` down on scan-only queries.
    class DistributedPlanner
      getter optimizer : LogicalOptimizer

      def initialize(@optimizer : LogicalOptimizer = LogicalOptimizer.default)
      end

      def plan_sql(session : Session, sql : String) : DistributedPlan
        plan(session.sql(sql).build)
      end

      def plan(logical_plan : LogicalPlan) : DistributedPlan
        optimized = @optimizer.optimize(logical_plan)
        pushed_filters, pushed_projections = collect_scan_pushdowns(optimized)

        # 1. Check for a splittable Aggregate in the unary spine
        if split = find_aggregate_split(optimized)
          ancestors, agg = split
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(agg.schema)
          )
          coord_post = rebuild_ancestors(ancestors, placeholder)
          hash_keys = (0...agg.group_exprs.size).to_a

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::PartialFinalAggregate,
            worker_plan: agg,
            coordinator_post_plan: coord_post,
            aggregate_node: agg,
            hash_key_columns: hash_keys,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
          )
        end

        # 2. Check for Top-N (Limit(skip, fetch) -> [Projection] -> Sort -> pushable child)
        if topn = find_topn_split(optimized)
          ancestors_above_limit, limit_node, middle_proj, sort_node = topn
          local_k = limit_node.skip + limit_node.fetch.not_nil!
          worker_topn = Plan::Limit.new(sort_node, 0_i64, local_k)

          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(sort_node.schema)
          )
          coord_sort = Plan::Sort.new(placeholder, sort_node.exprs)
          coord_mid : LogicalPlan = if mp = middle_proj
                                      Plan::Projection.new(coord_sort, mp.exprs)
                                    else
                                      coord_sort
                                    end
          coord_limit = Plan::Limit.new(coord_mid, limit_node.skip, limit_node.fetch)
          coord_post = rebuild_ancestors(ancestors_above_limit, coord_limit)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::TopN,
            worker_plan: worker_topn,
            coordinator_post_plan: coord_post,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
          )
        end

        # 3. Check for Distinct -> pushable child
        if dist = find_distinct_split(optimized)
          ancestors, distinct_node = dist
          placeholder = Plan::TableScan.new(
            DistributedPlan::STAGE_PLACEHOLDER_NAME,
            PlaceholderStageTable.new(distinct_node.schema)
          )
          coord_distinct = Plan::Distinct.new(placeholder)
          coord_post = rebuild_ancestors(ancestors, coord_distinct)

          return DistributedPlan.new(
            original_plan: logical_plan,
            optimized_plan: optimized,
            stage_kind: DistributedStageKind::Distinct,
            worker_plan: distinct_node,
            coordinator_post_plan: coord_post,
            pushed_filters: pushed_filters,
            pushed_projections: pushed_projections,
          )
        end

        # 4. General Scan / Filter / Projection (with optional Limit pushdown)
        ancestors, pushable = split_pushable_subtree(optimized)
        worker_plan : LogicalPlan = pushable
        if !ancestors.empty? && ancestors.last.is_a?(Plan::Limit)
          lim = ancestors.last.as(Plan::Limit)
          if f = lim.fetch
            worker_plan = Plan::Limit.new(pushable, 0_i64, lim.skip + f)
          end
        end

        placeholder = Plan::TableScan.new(
          DistributedPlan::STAGE_PLACEHOLDER_NAME,
          PlaceholderStageTable.new(worker_plan.schema)
        )
        coord_post = rebuild_ancestors(ancestors, placeholder)

        DistributedPlan.new(
          original_plan: logical_plan,
          optimized_plan: optimized,
          stage_kind: DistributedStageKind::ScanOnly,
          worker_plan: worker_plan,
          coordinator_post_plan: coord_post,
          pushed_filters: pushed_filters,
          pushed_projections: pushed_projections,
        )
      end

      # Walks down the unary spine looking for a `Plan::Aggregate` that can be
      # split into Partial (worker) -> Final (coordinator/reduce).
      private def find_aggregate_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Aggregate}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Aggregate
            if PartialAggregateBuilder.supports_partial_merge?(cur) && pushable_leaf_tree?(cur.input)
              return {ancestors, cur}
            end
            return nil
          when Plan::Limit, Plan::Sort, Plan::Projection, Plan::Filter, Plan::Window, Plan::Distinct
            ancestors << cur
            cur = cur.children[0]
          else
            return nil
          end
        end
      end

      # Looks for `Limit(skip, fetch != nil) -> [Projection] -> Sort -> pushable_tree`.
      private def find_topn_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Limit, Plan::Projection?, Plan::Sort}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Limit
            if cur.fetch
              child = cur.input
              if child.is_a?(Plan::Sort) && pushable_leaf_tree?(child.input)
                return {ancestors, cur, nil, child}
              elsif child.is_a?(Plan::Projection) && child.input.is_a?(Plan::Sort)
                sort = child.input.as(Plan::Sort)
                if pushable_leaf_tree?(sort.input)
                  return {ancestors, cur, child, sort}
                end
              end
            end
            ancestors << cur
            cur = cur.input
          when Plan::Projection
            ancestors << cur
            cur = cur.input
          else
            return nil
          end
        end
      end

      # Looks for `Distinct -> pushable_tree`.
      private def find_distinct_split(root : LogicalPlan) : {Array(LogicalPlan), Plan::Distinct}?
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          case cur
          when Plan::Distinct
            return {ancestors, cur} if pushable_leaf_tree?(cur.input)
            return nil
          when Plan::Limit, Plan::Sort, Plan::Projection
            ancestors << cur
            cur = cur.children[0]
          else
            return nil
          end
        end
      end

      private def split_pushable_subtree(root : LogicalPlan) : {Array(LogicalPlan), LogicalPlan}
        ancestors = [] of LogicalPlan
        cur = root
        loop do
          return {ancestors, cur} if pushable_leaf_tree?(cur)
          kids = cur.children
          break unless kids.size == 1
          ancestors << cur
          cur = kids[0]
        end
        {ancestors, cur}
      end

      # Returns true if the subtree contains only row-local pushable operators
      # (`TableScan`, `Filter`, `Projection`, `EmptyRelation`).
      private def pushable_leaf_tree?(node : LogicalPlan) : Bool
        case node
        when Plan::TableScan, Plan::EmptyRelation
          true
        when Plan::Filter
          pushable_leaf_tree?(node.input)
        when Plan::Projection
          pushable_leaf_tree?(node.input)
        else
          false
        end
      end

      private def rebuild_ancestors(ancestors : Array(LogicalPlan), base : LogicalPlan) : LogicalPlan
        cur = base
        ancestors.reverse_each do |anc|
          cur = anc.with_new_children([cur] of LogicalPlan)
        end
        cur
      end

      private def collect_scan_pushdowns(node : LogicalPlan) : {Array(LogicalExpr), Hash(String, Array(Int32)?)}
        filters = [] of LogicalExpr
        projections = {} of String => Array(Int32)?
        visit_pushdowns(node, filters, projections)
        {filters, projections}
      end

      private def visit_pushdowns(
        node : LogicalPlan,
        filters : Array(LogicalExpr),
        projections : Hash(String, Array(Int32)?),
      ) : Nil
        case node
        when Plan::TableScan
          filters.concat(node.filters)
          projections[node.table_name] = node.projection
        when Plan::Filter
          filters << node.predicate
        end
        node.children.each { |c| visit_pushdowns(c, filters, projections) }
      end
    end
  end
end
