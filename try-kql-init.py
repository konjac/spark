# KQL Demo - PySpark
# Run: .\try-kql.ps1 python
# Then paste these examples interactively, or run: exec(open('try-kql-init.py').read())

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("KQL Demo") \
    .config("spark.ui.enabled", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

spark.sql("""
CREATE OR REPLACE TEMP VIEW events AS
SELECT * FROM VALUES
  (1,  'ERROR', 'disk full',   '2024-01-01'),
  (2,  'WARN',  'low memory',  '2024-01-02'),
  (3,  'ERROR', 'timeout',     '2024-01-03'),
  (4,  'INFO',  'started',     '2024-01-04'),
  (5,  'ERROR', 'crash',       '2024-01-05'),
  (6,  'INFO',  'healthy',     '2024-01-06'),
  (7,  'WARN',  'disk slow',   '2024-01-07'),
  (8,  'ERROR', 'oom',         '2024-01-08'),
  (9,  'INFO',  'running',     '2024-01-09'),
  (10, 'ERROR', 'segfault',    '2024-01-10')
AS events(id, level, message, event_date)
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW users AS
SELECT * FROM VALUES
  (1, 'Alice',   30),
  (2, 'Bob',     25),
  (3, 'Charlie', 35)
AS users(user_id, name, age)
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW orders AS
SELECT * FROM VALUES
  (101, 1, 100.0),
  (102, 2, 200.0),
  (103, 1, 150.0),
  (104, 3, 50.0)
AS orders(order_id, user_id, amount)
""")

print()
print("=" * 60)
print("  KQL Demo - PySpark Ready!")
print("=" * 60)
print()
print("Sample tables: events, users, orders")
print()
print("Try these KQL queries:")
print()
print('  spark.kql("events").show()')
print('  spark.kql("events | where level == \'ERROR\'").show()')
print('  spark.kql("events | summarize count() by level").show()')
print('  spark.kql("events | sort by id desc | take 5").show()')
print('  spark.kql("users | join (orders) on user_id | project name, amount").show()')
print()
print("=" * 60)
print()
