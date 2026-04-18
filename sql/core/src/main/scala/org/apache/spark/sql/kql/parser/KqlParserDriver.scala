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

import org.antlr.v4.runtime._
import org.antlr.v4.runtime.atn.PredictionMode
import org.antlr.v4.runtime.misc.ParseCancellationException

import org.apache.spark.internal.Logging
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.parser.{KqlBaseLexer, KqlBaseParser, ParseErrorListener, ParseException}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.trees.Origin

/**
 * Parser driver for KQL (Kusto Query Language).
 *
 * Parses a KQL query string into a Spark Catalyst LogicalPlan using an ANTLR4-generated
 * parser and the [[KqlAstBuilder]] visitor.
 *
 * Usage:
 * {{{
 *   val parser = new KqlParserDriver()
 *   val logicalPlan = parser.parsePlan("StormEvents | where State == 'FLORIDA' | take 10")
 * }}}
 */
class KqlParserDriver extends Logging {

  private val astBuilder = new KqlAstBuilder()

  /**
   * Parse a KQL query string into a LogicalPlan.
   *
   * @param kqlText the KQL query text
   * @return the LogicalPlan representing the query
   * @throws ParseException if the KQL text cannot be parsed
   */
  def parsePlan(kqlText: String): LogicalPlan = {
    parse(kqlText) { parser =>
      astBuilder.visitKqlQuery(parser.kqlQuery())
    }
  }

  private def parse[T](command: String)(toResult: KqlBaseParser => T): T = {
    logDebug(s"Parsing KQL command: $command")

    val lexer = new KqlBaseLexer(
      new CaseInsensitiveCharStream(CharStreams.fromString(command)))
    lexer.removeErrorListeners()
    lexer.addErrorListener(ParseErrorListener)

    val tokenStream = new CommonTokenStream(lexer)
    val parser = new KqlBaseParser(tokenStream)
    parser.removeErrorListeners()
    parser.addErrorListener(ParseErrorListener)

    try {
      // Try with SLL prediction mode first (faster)
      parser.getInterpreter.setPredictionMode(PredictionMode.SLL)
      toResult(parser)
    } catch {
      case _: ParseCancellationException =>
        // Fall back to LL mode (slower but handles all grammars)
        tokenStream.seek(0)
        parser.reset()
        parser.getInterpreter.setPredictionMode(PredictionMode.LL)
        try {
          toResult(parser)
        } catch {
          case e: ParseException if e.command.isDefined =>
            throw e
          case e: ParseException =>
            throw e.withCommand(command)
        }
      case e: ParseException if e.command.isDefined =>
        throw e
      case e: ParseException =>
        throw e.withCommand(command)
    }
  }
}

/**
 * A CharStream wrapper that makes the lexer case-insensitive for keyword matching,
 * while preserving the original text for identifiers and literals.
 */
private[parser] class CaseInsensitiveCharStream(wrapped: CodePointCharStream) extends CharStream {
  override def consume(): Unit = wrapped.consume()
  override def getSourceName: String = wrapped.getSourceName
  override def index(): Int = wrapped.index()
  override def mark(): Int = wrapped.mark()
  override def release(marker: Int): Unit = wrapped.release(marker)
  override def seek(where: Int): Unit = wrapped.seek(where)
  override def size(): Int = wrapped.size()
  override def getText(interval: org.antlr.v4.runtime.misc.Interval): String =
    wrapped.getText(interval)

  override def LA(i: Int): Int = {
    val la = wrapped.LA(i)
    if (la == 0 || la == IntStream.EOF) la
    else Character.toLowerCase(la)
  }
}
