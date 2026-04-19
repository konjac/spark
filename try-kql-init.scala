import org.apache.spark.sql.SparkSession
import scala.io.StdIn

object KqlDemo {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .master("local[*]")
      .appName("KQL Demo")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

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
        |  (1, 'Alice', 30), (2, 'Bob', 25), (3, 'Charlie', 35)
        |AS users(user_id, name, age)""".stripMargin)

    spark.sql(
      """CREATE OR REPLACE TEMP VIEW orders AS
        |SELECT * FROM VALUES
        |  (101, 1, 100.0), (102, 2, 200.0), (103, 1, 150.0), (104, 3, 50.0)
        |AS orders(order_id, user_id, amount)""".stripMargin)

    println()
    println("=" * 60)
    println("  KQL Demo - Interactive REPL")
    println("=" * 60)
    println()
    println("Tables: events, users, orders")
    println()
    println("Examples:")
    println("  events")
    println("  events | where level == 'ERROR'")
    println("  events | summarize count() by level")
    println("  events | sort by id desc | take 5")
    println("  users | join (orders) on user_id | project name, amount")
    println()
    println("Type :quit to exit, :sql <query> for SQL mode")
    println("=" * 60)
    println()

    var running = true
    while (running) {
      print("kql> ")
      val line = StdIn.readLine()
      if (line == null || line.trim == ":quit" || line.trim == ":q") {
        running = false
      } else if (line.trim.isEmpty) {
        // skip
      } else if (line.trim.startsWith(":sql ")) {
        try {
          spark.sql(line.trim.drop(5)).show(truncate = false)
        } catch {
          case e: Exception => println(s"Error: ${e.getMessage}")
        }
      } else {
        try {
          spark.kql(line.trim).show(truncate = false)
        } catch {
          case e: Exception => println(s"Error: ${e.getMessage}")
        }
      }
    }

    spark.stop()
    println("Bye!")
  }
}
