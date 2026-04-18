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

import java.util.Locale

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.test.SharedSparkSession

/**
 * End-to-end tests for KQL (Kusto Query Language) support via `spark.kql()`.
 */
class KqlEndToEndSuite extends QueryTest with SharedSparkSession {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql(
      """CREATE OR REPLACE TEMP VIEW events AS
        |SELECT * FROM VALUES
        |  (1, 'ERROR', 'disk full', '2024-01-01'),
        |  (2, 'WARN', 'low memory', '2024-01-02'),
        |  (3, 'ERROR', 'timeout', '2024-01-03'),
        |  (4, 'INFO', 'started', '2024-01-04'),
        |  (5, 'ERROR', 'crash', '2024-01-05'),
        |  (6, 'INFO', 'healthy', '2024-01-06'),
        |  (7, 'WARN', 'disk slow', '2024-01-07'),
        |  (8, 'ERROR', 'oom', '2024-01-08'),
        |  (9, 'INFO', 'running', '2024-01-09'),
        |  (10, 'ERROR', 'segfault', '2024-01-10')
        |AS events(id, level, message, event_date)""".stripMargin)

    spark.sql(
      """CREATE OR REPLACE TEMP VIEW users AS
        |SELECT * FROM VALUES
        |  (1, 'Alice', 30),
        |  (2, 'Bob', 25),
        |  (3, 'Charlie', 35)
        |AS users(user_id, name, age)""".stripMargin)

    spark.sql(
      """CREATE OR REPLACE TEMP VIEW orders AS
        |SELECT * FROM VALUES
        |  (101, 1, 100.0),
        |  (102, 2, 200.0),
        |  (103, 1, 150.0),
        |  (104, 3, 50.0)
        |AS orders(order_id, user_id, amount)""".stripMargin)
  }

  // --- Basic table reference ---

  test("simple table reference") {
    val df = spark.kql("events")
    assert(df.count() == 10)
  }

  // --- where operator ---

  test("where with equality") {
    val df = spark.kql("events | where level == 'ERROR'")
    assert(df.count() == 5)
  }

  test("where with comparison") {
    val df = spark.kql("events | where id > 5")
    assert(df.count() == 5)
  }

  test("where with and/or") {
    val df = spark.kql("events | where level == 'ERROR' and id > 5")
    assert(df.count() == 2)
  }

  test("where with not") {
    val df = spark.kql("events | where not level == 'INFO'")
    assert(df.count() == 7)
  }

  // --- project operator ---

  test("project columns") {
    val df = spark.kql("events | project id, level")
    assert(df.columns.toSeq == Seq("id", "level"))
    assert(df.count() == 10)
  }

  test("project with alias") {
    val df = spark.kql("events | project event_id = id, severity = level")
    assert(df.columns.toSeq == Seq("event_id", "severity"))
    assert(df.count() == 10)
  }

  // --- extend operator ---

  test("extend with computed column") {
    val df = spark.kql("events | extend doubled_id = id * 2")
    assert(df.columns.contains("doubled_id"))
    checkAnswer(
      df.select("id", "doubled_id").where("id == 1"),
      Row(1, 2) :: Nil)
  }

  // --- take / limit operator ---

  test("take") {
    val df = spark.kql("events | take 3")
    assert(df.count() == 3)
  }

  test("limit") {
    val df = spark.kql("events | limit 5")
    assert(df.count() == 5)
  }

  // --- sort operator ---

  test("sort by ascending") {
    val df = spark.kql("events | sort by id asc | take 3")
    checkAnswer(df.select("id"), Row(1) :: Row(2) :: Row(3) :: Nil)
  }

  test("sort by descending") {
    val df = spark.kql("events | sort by id desc | take 3")
    checkAnswer(df.select("id"), Row(10) :: Row(9) :: Row(8) :: Nil)
  }

  // --- top operator ---

  test("top N by column") {
    val df = spark.kql("events | top 3 by id desc")
    checkAnswer(df.select("id"), Row(10) :: Row(9) :: Row(8) :: Nil)
  }

  // --- count operator ---

  test("count") {
    val df = spark.kql("events | count")
    checkAnswer(df, Row(10) :: Nil)
  }

  test("count after where") {
    val df = spark.kql("events | where level == 'ERROR' | count")
    checkAnswer(df, Row(5) :: Nil)
  }

  // --- distinct operator ---

  test("distinct") {
    val df = spark.kql("events | project level | distinct")
    assert(df.count() == 3)
  }

  // --- summarize operator ---

  test("summarize count") {
    val df = spark.kql("events | summarize cnt = count()")
    checkAnswer(df, Row(10) :: Nil)
  }

  test("summarize count by group") {
    val df = spark.kql("events | summarize cnt = count() by level")
    assert(df.count() == 3)
    assert(df.columns.toSet == Set("level", "cnt"))
  }

  test("summarize sum") {
    val df = spark.kql("orders | summarize total = sum(amount)")
    checkAnswer(df, Row(500.0) :: Nil)
  }

  test("summarize with multiple aggregations") {
    val df = spark.kql("orders | summarize total = sum(amount), cnt = count() by user_id")
    assert(df.count() == 3)
    assert(df.columns.toSet == Set("user_id", "total", "cnt"))
  }

  // --- project-away operator ---

  test("project-away") {
    val df = spark.kql("events | project-away message, event_date")
    assert(df.columns.toSeq == Seq("id", "level"))
  }

  // --- project-rename operator ---

  test("project-rename") {
    val df = spark.kql("events | project-rename severity = level")
    assert(df.columns.contains("severity"))
    assert(!df.columns.contains("level"))
    assert(df.count() == 10)
  }

  // --- join operator ---

  test("join inner") {
    val df = spark.kql(
      "users | join kind=inner (orders) on $left.user_id == $right.user_id")
    assert(df.count() == 4)
  }

  // --- chained operators ---

  test("chained: where + project + sort + take") {
    val df = spark.kql(
      "events | where level == 'ERROR' | project id, message | sort by id desc | take 2")
    assert(df.count() == 2)
    assert(df.columns.toSeq == Seq("id", "message"))
  }

  test("chained: summarize + sort") {
    val df = spark.kql(
      "events | summarize cnt = count() by level | sort by cnt desc")
    val rows = df.collect()
    assert(rows.length == 3)
  }

  // --- string operators ---

  test("where contains") {
    val df = spark.kql("events | where message contains 'disk'")
    assert(df.count() == 2)
  }

  test("where startswith") {
    val df = spark.kql("events | where message startswith 'disk'")
    assert(df.count() == 2)
  }

  // --- in operator ---

  test("where in") {
    val df = spark.kql("events | where level in ('ERROR', 'WARN')")
    assert(df.count() == 7)
  }

  // --- functions ---

  test("function: isnull") {
    val df = spark.kql("events | extend is_null = isnull(message)")
    assert(df.columns.contains("is_null"))
  }

  test("function: toupper") {
    val df = spark.kql("events | extend upper_level = toupper(level) | take 1")
    val row = df.select("upper_level").head()
    assert(row.getString(0) == row.getString(0).toUpperCase(Locale.ROOT))
  }

  test("function: strlen") {
    val df = spark.kql("events | extend msg_len = strlen(message)")
    assert(df.columns.contains("msg_len"))
  }

  test("function: iff") {
    val df = spark.kql("events | extend is_error = iff(level == 'ERROR', 'yes', 'no')")
    val errorCount = df.where("is_error == 'yes'").count()
    assert(errorCount == 5)
  }

  // --- case insensitive keywords ---

  test("case insensitive KQL keywords") {
    val df = spark.kql("events | WHERE level == 'ERROR' | TAKE 3")
    assert(df.count() == 3)
  }

  // --- error handling ---

  test("invalid KQL syntax") {
    intercept[Exception] {
      spark.kql("events | invalid_operator foo")
    }
  }
}
