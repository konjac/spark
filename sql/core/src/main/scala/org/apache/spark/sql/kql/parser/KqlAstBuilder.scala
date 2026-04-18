/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.kql.parser

import java.sql.Timestamp
import java.time.{Duration, LocalDateTime}
import java.time.format.DateTimeFormatter

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedAttribute, UnresolvedFunction, UnresolvedRelation, UnresolvedStar, UnresolvedStarWithColumnsRenames}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.parser.{KqlBaseParser, KqlBaseParserBaseVisitor}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types._

/**
 * AST builder that converts a KQL ANTLR parse tree into Spark Catalyst LogicalPlan nodes.
 *
 * KQL is a pipe-based query language where queries are structured as:
 *   TableName | operator1 | operator2 | ...
 *
 * Each operator transforms the input relation, producing a chain of LogicalPlan nodes.
 */
class KqlAstBuilder extends KqlBaseParserBaseVisitor[AnyRef] {

  override def visitKqlQuery(ctx: KqlBaseParser.KqlQueryContext): LogicalPlan = {
    val tableParts = ctx.tableRef().identifierOrKeyword().asScala.map(_.getText).toSeq
    var plan: LogicalPlan = UnresolvedRelation(tableParts)

    ctx.tabularOperator().asScala.foreach { opCtx =>
      plan = visitTabularOperator(opCtx, plan)
    }
    plan
  }

  private def visitTabularOperator(
      ctx: KqlBaseParser.TabularOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    if (ctx.whereOperator() != null) {
      visitWhereOp(ctx.whereOperator(), child)
    } else if (ctx.projectOperator() != null) {
      visitProjectOp(ctx.projectOperator(), child)
    } else if (ctx.projectAwayOperator() != null) {
      visitProjectAwayOp(ctx.projectAwayOperator(), child)
    } else if (ctx.projectRenameOperator() != null) {
      visitProjectRenameOp(ctx.projectRenameOperator(), child)
    } else if (ctx.extendOperator() != null) {
      visitExtendOp(ctx.extendOperator(), child)
    } else if (ctx.summarizeOperator() != null) {
      visitSummarizeOp(ctx.summarizeOperator(), child)
    } else if (ctx.sortOperator() != null) {
      visitSortOp(ctx.sortOperator(), child)
    } else if (ctx.takeOperator() != null) {
      visitTakeOp(ctx.takeOperator(), child)
    } else if (ctx.topOperator() != null) {
      visitTopOp(ctx.topOperator(), child)
    } else if (ctx.countOperator() != null) {
      visitCountOp(child)
    } else if (ctx.distinctOperator() != null) {
      visitDistinctOp(child)
    } else if (ctx.joinOperator() != null) {
      visitJoinOp(ctx.joinOperator(), child)
    } else if (ctx.unionOperator() != null) {
      visitUnionOp(ctx.unionOperator(), child)
    } else if (ctx.mvExpandOperator() != null) {
      visitMvExpandOp(ctx.mvExpandOperator(), child)
    } else {
      throw new IllegalArgumentException(s"Unsupported tabular operator: ${ctx.getText}")
    }
  }

  // where <predicate>
  private def visitWhereOp(
      ctx: KqlBaseParser.WhereOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val condition = visitExpression(ctx.expression())
    Filter(condition, child)
  }

  // project <namedExprList>
  private def visitProjectOp(
      ctx: KqlBaseParser.ProjectOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val exprs = visitNamedExpressionList(ctx.namedExpressionList())
    Project(exprs.map(toNamedExpression), child)
  }

  // project-away <identifierList>
  private def visitProjectAwayOp(
      ctx: KqlBaseParser.ProjectAwayOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val cols = ctx.identifierList().identifierOrKeyword().asScala.map(_.getText).toSeq
    val colExprs = cols.map(c => UnresolvedAttribute(Seq(c)))
    DataFrameDropColumns(colExprs, child)
  }

  // project-rename <newName> = <oldName>
  private def visitProjectRenameOp(
      ctx: KqlBaseParser.ProjectRenameOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val renames = ctx.renameList().renameItem().asScala.map { item =>
      val newName = item.identifierOrKeyword(0).getText
      val oldName = item.identifierOrKeyword(1).getText
      (oldName, newName)
    }
    val (oldNames, newNames) = renames.unzip
    Project(
      Seq(UnresolvedStarWithColumnsRenames(oldNames.toSeq, newNames.toSeq)),
      child)
  }

  // extend <namedExprList>
  private def visitExtendOp(
      ctx: KqlBaseParser.ExtendOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val exprs = visitNamedExpressionList(ctx.namedExpressionList())
    val newCols = exprs.map(toNamedExpression)
    Project(Seq(UnresolvedStar(None)) ++ newCols, child)
  }

  // summarize <aggExprs> [by <groupExprs>]
  private def visitSummarizeOp(
      ctx: KqlBaseParser.SummarizeOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val namedExprLists = ctx.namedExpressionList().asScala.toSeq
    val aggExprs = visitNamedExpressionList(namedExprLists.head).map(toNamedExpression)
    val groupExprs = if (namedExprLists.size > 1) {
      visitNamedExpressionList(namedExprLists(1)).map(toNamedExpression)
    } else {
      Seq.empty
    }
    Aggregate(groupExprs, groupExprs ++ aggExprs, child)
  }

  // sort by <sortExprList>
  private def visitSortOp(
      ctx: KqlBaseParser.SortOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val sortOrders = visitSortExpressionList(ctx.sortExpressionList())
    Sort(sortOrders, global = true, child)
  }

  // take <n>
  private def visitTakeOp(
      ctx: KqlBaseParser.TakeOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val limitExpr = visitExpression(ctx.expression())
    Limit(limitExpr, child)
  }

  // top <n> by <sortExprList>
  private def visitTopOp(
      ctx: KqlBaseParser.TopOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val limitExpr = visitExpression(ctx.expression())
    val sortOrders = visitSortExpressionList(ctx.sortExpressionList())
    Limit(limitExpr, Sort(sortOrders, global = true, child))
  }

  // count
  private def visitCountOp(child: LogicalPlan): LogicalPlan = {
    Aggregate(
      Nil,
      Seq(Alias(Count(Seq(Literal(1))).toAggregateExpression(), "Count")()),
      child)
  }

  // distinct
  private def visitDistinctOp(child: LogicalPlan): LogicalPlan = {
    Distinct(child)
  }

  // join
  private def visitJoinOp(
      ctx: KqlBaseParser.JoinOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val joinType = if (ctx.joinKind() != null) {
      ctx.joinKind().getText.toLowerCase match {
        case "inner" => Inner
        case "leftouter" => LeftOuter
        case "rightouter" => RightOuter
        case "fullouter" => FullOuter
        case "leftanti" => LeftAnti
        case "leftsemi" => LeftSemi
        case _ => Inner
      }
    } else {
      Inner
    }

    val rightSource = visitJoinSource(ctx.joinSource())

    // Wrap with SubqueryAlias so $left.col and $right.col resolve
    val leftAliased = SubqueryAlias("$left", child)
    val rightAliased = SubqueryAlias("$right", rightSource)

    val conditions = ctx.joinConditionList().joinCondition().asScala.map { jc =>
      visitExpression(jc.expression())
    }
    val condition = if (conditions.size == 1) {
      Some(conditions.head)
    } else {
      Some(conditions.reduce(And))
    }
    Join(leftAliased, rightAliased, joinType, condition, JoinHint.NONE)
  }

  private def visitJoinSource(ctx: KqlBaseParser.JoinSourceContext): LogicalPlan = {
    val tableParts = ctx.tableRef().identifierOrKeyword().asScala.map(_.getText).toSeq
    var plan: LogicalPlan = UnresolvedRelation(tableParts)
    ctx.tabularOperator().asScala.foreach { opCtx =>
      plan = visitTabularOperator(opCtx, plan)
    }
    plan
  }

  // union
  private def visitUnionOp(
      ctx: KqlBaseParser.UnionOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val sources = ctx.joinSource().asScala.map(visitJoinSource).toSeq
    Union(child +: sources)
  }

  // mv-expand: explode the array column, replacing the original with expanded values
  private def visitMvExpandOp(
      ctx: KqlBaseParser.MvExpandOperatorContext,
      child: LogicalPlan): LogicalPlan = {
    val colName = ctx.identifierOrKeyword().getText
    val col = UnresolvedAttribute(Seq(colName))
    val tempName = s"_kql_mvexpand_$colName"
    // Generate with a temp output name to avoid duplicate column names
    val generated = Generate(
      Explode(col),
      unrequiredChildIndex = Nil,
      outer = false,
      qualifier = None,
      generatorOutput = Seq(UnresolvedAttribute(Seq(tempName))),
      child)
    // Drop the original array column and rename the expanded column
    val dropped = DataFrameDropColumns(Seq(UnresolvedAttribute(Seq(colName))), generated)
    Project(
      Seq(UnresolvedStarWithColumnsRenames(Seq(tempName), Seq(colName))),
      dropped)
  }

  // --- Expression visitors ---

  def visitExpression(ctx: KqlBaseParser.ExpressionContext): Expression = {
    visitOrExpression(ctx.orExpression())
  }

  private def visitOrExpression(ctx: KqlBaseParser.OrExpressionContext): Expression = {
    val exprs = ctx.andExpression().asScala.map(visitAndExpression)
    exprs.reduce(Or)
  }

  private def visitAndExpression(ctx: KqlBaseParser.AndExpressionContext): Expression = {
    val exprs = ctx.notExpression().asScala.map(visitNotExpression)
    exprs.reduce(And)
  }

  private def visitNotExpression(ctx: KqlBaseParser.NotExpressionContext): Expression = {
    if (ctx.KQL_NOT() != null) {
      Not(visitNotExpression(ctx.notExpression()))
    } else {
      visitComparisonExpression(ctx.comparisonExpression())
    }
  }

  private def visitComparisonExpression(
      ctx: KqlBaseParser.ComparisonExpressionContext): Expression = {
    ctx match {
      case c: KqlBaseParser.ComparisonContext =>
        val left = visitAdditiveExpression(c.additiveExpression(0))
        val right = visitAdditiveExpression(c.additiveExpression(1))
        val op = c.comparisonOp().getText
        op match {
          case "==" => EqualTo(left, right)
          case "!=" => Not(EqualTo(left, right))
          case "<" => LessThan(left, right)
          case ">" => GreaterThan(left, right)
          case "<=" => LessThanOrEqual(left, right)
          case ">=" => GreaterThanOrEqual(left, right)
        }
      case c: KqlBaseParser.BetweenExprContext =>
        val expr = visitAdditiveExpression(c.additiveExpression())
        val lower = visitExpression(c.expression(0))
        val upper = visitExpression(c.expression(1))
        And(GreaterThanOrEqual(expr, lower), LessThanOrEqual(expr, upper))
      case c: KqlBaseParser.InExprContext =>
        val expr = visitAdditiveExpression(c.additiveExpression())
        val list = c.expressionList().expression().asScala.map(visitExpression).toSeq
        In(expr, list)
      case c: KqlBaseParser.NotInExprContext =>
        val expr = visitAdditiveExpression(c.additiveExpression())
        val list = c.expressionList().expression().asScala.map(visitExpression).toSeq
        Not(In(expr, list))
      case c: KqlBaseParser.ContainsExprContext =>
        buildContains(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false)
      case c: KqlBaseParser.NotContainsExprContext =>
        Not(buildContains(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false))
      case c: KqlBaseParser.ContainsCsExprContext =>
        buildContains(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true)
      case c: KqlBaseParser.NotContainsCsExprContext =>
        Not(buildContains(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true))
      case c: KqlBaseParser.StartsWithExprContext =>
        buildStartsWith(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false)
      case c: KqlBaseParser.NotStartsWithExprContext =>
        Not(buildStartsWith(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false))
      case c: KqlBaseParser.StartsWithCsExprContext =>
        buildStartsWith(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true)
      case c: KqlBaseParser.NotStartsWithCsExprContext =>
        Not(buildStartsWith(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true))
      case c: KqlBaseParser.EndsWithExprContext =>
        buildEndsWith(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false)
      case c: KqlBaseParser.NotEndsWithExprContext =>
        Not(buildEndsWith(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false))
      case c: KqlBaseParser.EndsWithCsExprContext =>
        buildEndsWith(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true)
      case c: KqlBaseParser.NotEndsWithCsExprContext =>
        Not(buildEndsWith(
          c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true))
      case c: KqlBaseParser.HasExprContext =>
        buildHas(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false)
      case c: KqlBaseParser.NotHasExprContext =>
        Not(buildHas(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = false))
      case c: KqlBaseParser.HasCsExprContext =>
        buildHas(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true)
      case c: KqlBaseParser.NotHasCsExprContext =>
        Not(buildHas(c.additiveExpression(0), c.additiveExpression(1), caseSensitive = true))
      case c: KqlBaseParser.MatchesRegexExprContext =>
        val left = visitAdditiveExpression(c.additiveExpression(0))
        val right = visitAdditiveExpression(c.additiveExpression(1))
        RLike(left, right)
      case c: KqlBaseParser.PassThroughContext =>
        visitAdditiveExpression(c.additiveExpression())
    }
  }

  private def buildContains(
      leftCtx: KqlBaseParser.AdditiveExpressionContext,
      rightCtx: KqlBaseParser.AdditiveExpressionContext,
      caseSensitive: Boolean): Expression = {
    val left = visitAdditiveExpression(leftCtx)
    val right = visitAdditiveExpression(rightCtx)
    if (caseSensitive) {
      Contains(left, right)
    } else {
      Contains(Lower(left), Lower(right))
    }
  }

  private def buildStartsWith(
      leftCtx: KqlBaseParser.AdditiveExpressionContext,
      rightCtx: KqlBaseParser.AdditiveExpressionContext,
      caseSensitive: Boolean): Expression = {
    val left = visitAdditiveExpression(leftCtx)
    val right = visitAdditiveExpression(rightCtx)
    if (caseSensitive) {
      StartsWith(left, right)
    } else {
      StartsWith(Lower(left), Lower(right))
    }
  }

  private def buildEndsWith(
      leftCtx: KqlBaseParser.AdditiveExpressionContext,
      rightCtx: KqlBaseParser.AdditiveExpressionContext,
      caseSensitive: Boolean): Expression = {
    val left = visitAdditiveExpression(leftCtx)
    val right = visitAdditiveExpression(rightCtx)
    if (caseSensitive) {
      EndsWith(left, right)
    } else {
      EndsWith(Lower(left), Lower(right))
    }
  }

  private def buildHas(
      leftCtx: KqlBaseParser.AdditiveExpressionContext,
      rightCtx: KqlBaseParser.AdditiveExpressionContext,
      caseSensitive: Boolean): Expression = {
    // KQL 'has' checks for whole-word containment. We approximate with contains.
    buildContains(leftCtx, rightCtx, caseSensitive)
  }

  private def visitAdditiveExpression(
      ctx: KqlBaseParser.AdditiveExpressionContext): Expression = {
    val terms = ctx.multiplicativeExpression().asScala.map(visitMultiplicativeExpression)
    if (terms.size == 1) return terms.head

    val ops = (0 until ctx.getChildCount).flatMap { i =>
      val child = ctx.getChild(i)
      child.getText match {
        case "+" | "-" => Some(child.getText)
        case _ => None
      }
    }

    var result = terms.head
    ops.zip(terms.tail).foreach { case (op, term) =>
      result = op match {
        case "+" => Add(result, term)
        case "-" => Subtract(result, term)
      }
    }
    result
  }

  private def visitMultiplicativeExpression(
      ctx: KqlBaseParser.MultiplicativeExpressionContext): Expression = {
    val factors = ctx.unaryExpression().asScala.map(visitUnaryExpression)
    if (factors.size == 1) return factors.head

    val ops = (0 until ctx.getChildCount).flatMap { i =>
      val child = ctx.getChild(i)
      child.getText match {
        case "*" | "/" | "%" => Some(child.getText)
        case _ => None
      }
    }

    var result = factors.head
    ops.zip(factors.tail).foreach { case (op, factor) =>
      result = op match {
        case "*" => Multiply(result, factor)
        case "/" => Divide(result, factor)
        case "%" => Remainder(result, factor)
      }
    }
    result
  }

  private def visitUnaryExpression(ctx: KqlBaseParser.UnaryExpressionContext): Expression = {
    if (ctx.MINUS() != null) {
      UnaryMinus(visitUnaryExpression(ctx.unaryExpression()))
    } else if (ctx.PLUS() != null) {
      visitUnaryExpression(ctx.unaryExpression())
    } else {
      visitPrimaryExpression(ctx.primaryExpression())
    }
  }

  private def visitPrimaryExpression(ctx: KqlBaseParser.PrimaryExpressionContext): Expression = {
    ctx match {
      case c: KqlBaseParser.LiteralExprContext =>
        visitLiteral(c.literal())
      case c: KqlBaseParser.FunctionCallExprContext =>
        visitFunctionCallExpr(c.functionCall())
      case c: KqlBaseParser.ColumnRefExprContext =>
        visitColumnRefExpr(c.columnRef())
      case c: KqlBaseParser.ParenExprContext =>
        visitExpression(c.expression())
      case c: KqlBaseParser.ArrayAccessExprContext =>
        val base = visitPrimaryExpression(c.primaryExpression())
        val index = visitExpression(c.expression())
        UnresolvedExtractValue(base, index)
      case c: KqlBaseParser.DotAccessExprContext =>
        val base = visitPrimaryExpression(c.primaryExpression())
        val field = c.identifierOrKeyword().getText
        UnresolvedExtractValue(base, Literal(field))
    }
  }

  private def visitFunctionCallExpr(ctx: KqlBaseParser.FunctionCallContext): Expression = {
    val funcName = ctx.identifierOrKeyword().getText.toLowerCase
    val args = if (ctx.expression() != null) {
      ctx.expression().asScala.map(visitExpression).toSeq
    } else {
      Seq.empty
    }

    funcName match {
      case "count" if args.isEmpty =>
        Count(Seq(Literal(1))).toAggregateExpression()
      case "count" =>
        Count(args).toAggregateExpression()
      case "sum" =>
        Sum(args.head).toAggregateExpression()
      case "avg" =>
        Average(args.head).toAggregateExpression()
      case "min" =>
        Min(args.head).toAggregateExpression()
      case "max" =>
        Max(args.head).toAggregateExpression()
      case "dcount" =>
        // dcount maps to approx_count_distinct
        HyperLogLogPlusPlus(args.head).toAggregateExpression()
      case "percentile" if args.size >= 2 =>
        new Percentile(args.head, args(1)).toAggregateExpression()
      case "isnull" =>
        IsNull(args.head)
      case "isnotnull" =>
        IsNotNull(args.head)
      case "isempty" =>
        Or(IsNull(args.head), EqualTo(args.head, Literal("")))
      case "isnotempty" =>
        And(IsNotNull(args.head), Not(EqualTo(args.head, Literal(""))))
      case "strlen" =>
        Length(args.head)
      case "toupper" =>
        Upper(args.head)
      case "tolower" =>
        Lower(args.head)
      case "trim" =>
        StringTrim(args.head)
      case "substring" if args.size >= 2 =>
        if (args.size >= 3) {
          Substring(args.head, Add(args(1), Literal(1)), args(2))
        } else {
          Substring(args.head, Add(args(1), Literal(1)), Literal(Integer.MAX_VALUE))
        }
      case "strcat" =>
        Concat(args)
      case "tostring" =>
        Cast(args.head, StringType)
      case "toint" =>
        Cast(args.head, IntegerType)
      case "tolong" =>
        Cast(args.head, LongType)
      case "toreal" | "todouble" =>
        Cast(args.head, DoubleType)
      case "tobool" | "toboolean" =>
        Cast(args.head, BooleanType)
      case "now" =>
        CurrentTimestamp()
      case "ago" =>
        Subtract(CurrentTimestamp(), args.head)
      case "iff" if args.size >= 3 =>
        If(args.head, args(1), args(2))
      case "coalesce" =>
        Coalesce(args)
      case "round" if args.size >= 2 =>
        Round(args.head, args(1))
      case "round" =>
        Round(args.head, Literal(0))
      case "abs" =>
        Abs(args.head)
      case "ceiling" | "ceil" =>
        Ceil(args.head)
      case "floor" =>
        Floor(args.head)
      case "log" =>
        Logarithm(Literal(Math.E), args.head)
      case "log10" =>
        Logarithm(Literal(10.0), args.head)
      case "sqrt" =>
        Sqrt(args.head)
      case "pow" | "power" if args.size >= 2 =>
        Pow(args.head, args(1))
      case "bin" if args.size >= 2 =>
        // bin(value, roundTo) -- round down to nearest multiple
        Multiply(Floor(Divide(args.head, args(1))), args(1))
      case other =>
        // Fall back to unresolved function for extensibility
        UnresolvedFunction(Seq(other), args, isDistinct = false)
    }
  }

  private def visitColumnRefExpr(ctx: KqlBaseParser.ColumnRefContext): Expression = {
    ctx match {
      case c: KqlBaseParser.LeftColumnRefContext =>
        UnresolvedAttribute(Seq("$left", c.identifierOrKeyword().getText))
      case c: KqlBaseParser.RightColumnRefContext =>
        UnresolvedAttribute(Seq("$right", c.identifierOrKeyword().getText))
      case c: KqlBaseParser.SimpleColumnRefContext =>
        UnresolvedAttribute(Seq(c.identifierOrKeyword().getText))
    }
  }

  private def visitLiteral(ctx: KqlBaseParser.LiteralContext): Expression = {
    ctx match {
      case _: KqlBaseParser.IntLiteralContext =>
        val text = ctx.getText
        val value = text.toLong
        if (value >= Int.MinValue && value <= Int.MaxValue) {
          Literal(value.toInt, IntegerType)
        } else {
          Literal(value, LongType)
        }
      case _: KqlBaseParser.DecimalLiteralContext =>
        Literal(BigDecimal(ctx.getText), DecimalType.SYSTEM_DEFAULT)
      case _: KqlBaseParser.RealLiteralContext =>
        Literal(ctx.getText.toDouble, DoubleType)
      case c: KqlBaseParser.StringLiteralContext =>
        val text = c.STRING_LITERAL().getText
        // Strip surrounding quotes and unescape
        val unquoted = text.substring(1, text.length - 1)
          .replace("\\'", "'")
          .replace("\\\"", "\"")
          .replace("\\\\", "\\")
          .replace("\\n", "\n")
          .replace("\\t", "\t")
          .replace("\\r", "\r")
        Literal(unquoted, StringType)
      case _: KqlBaseParser.TrueLiteralContext =>
        Literal(true, BooleanType)
      case _: KqlBaseParser.FalseLiteralContext =>
        Literal(false, BooleanType)
      case _: KqlBaseParser.NullLiteralContext =>
        Literal(null, NullType)
      case c: KqlBaseParser.DatetimeLiteralContext =>
        val text = c.STRING_LITERAL().getText
        val dtStr = text.substring(1, text.length - 1)
        // Try parsing as ISO datetime
        val ts = Timestamp.valueOf(
          LocalDateTime.parse(dtStr, DateTimeFormatter.ISO_LOCAL_DATE_TIME))
        Literal(ts, TimestampType)
      case c: KqlBaseParser.TimespanLiteralContext =>
        val text = c.STRING_LITERAL().getText
        val tsStr = text.substring(1, text.length - 1)
        val duration = Duration.parse("PT" + tsStr.toUpperCase)
        Literal(duration.toNanos / 1000, LongType)
    }
  }

  private def visitNamedExpressionList(
      ctx: KqlBaseParser.NamedExpressionListContext): Seq[Expression] = {
    ctx.namedExpression().asScala.map { ne =>
      if (ne.identifierOrKeyword() != null && ne.ASSIGN() != null) {
        val name = ne.identifierOrKeyword().getText
        val expr = visitExpression(ne.expression())
        Alias(expr, name)()
      } else {
        visitExpression(ne.expression())
      }
    }.toSeq
  }

  private def visitSortExpressionList(
      ctx: KqlBaseParser.SortExpressionListContext): Seq[SortOrder] = {
    ctx.sortExpression().asScala.map { se =>
      val expr = visitExpression(se.expression())
      val direction = if (se.sortOrder() != null && se.sortOrder().KQL_DESC() != null) {
        Descending
      } else {
        Ascending
      }
      val nullOrdering = if (se.nullsOrder() != null) {
        if (se.nullsOrder().KQL_FIRST() != null) NullsFirst else NullsLast
      } else {
        direction.defaultNullOrdering
      }
      SortOrder(expr, direction, nullOrdering, Seq.empty)
    }.toSeq
  }

  private def toNamedExpression(expr: Expression): NamedExpression = {
    expr match {
      case ne: NamedExpression => ne
      case other => UnresolvedAlias(other)
    }
  }
}
