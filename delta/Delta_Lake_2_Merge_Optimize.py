# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake 2: MERGE and keeping the table tidy
# MAGIC
# MAGIC **Class of 31 Dec · runs on Databricks Free Edition (serverless) · managed table only**
# MAGIC
# MAGIC Same online shop, same `workspace.default.orders` table. Today a third file arrives, and it is not as simple as the first two.
# MAGIC
# MAGIC | Part | What we do |
# MAGIC |---|---|
# MAGIC | 0 | Rebuild yesterday's table (day 1 + day 2 files) |
# MAGIC | 1 | The day 3 file: new orders **and** changed old orders |
# MAGIC | 2 | The wrong way: append. See the duplicates |
# MAGIC | 3 | Undo with RESTORE |
# MAGIC | 4 | The right way: MERGE |
# MAGIC | 5 | Read the history: how many inserted, how many updated |
# MAGIC | 6 | Run the MERGE again: safe to re-run |
# MAGIC | 7 | Many small files, and OPTIMIZE |
# MAGIC | 8 | Deletion vectors: how a DELETE really works |
# MAGIC | 9 | Change Data Feed: a first look, no code |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Rebuild yesterday's table
# MAGIC
# MAGIC Quick recap in four cells: drop, create, load day 1, load day 2.
# MAGIC
# MAGIC **Before you run:** upload `orders_day3.csv` to the same volume as yesterday.
# MAGIC Catalog → `workspace` → `default` → Volumes → `landing` → **Upload to this volume**.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.landing

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/default/landing/"))

# COMMAND ----------

# MAGIC %md
# MAGIC You should see three files: day 1, day 2, day 3.
# MAGIC
# MAGIC **Only if a file is missing:** remove the `#` marks in the next cell and run it. It writes all three files for you.

# COMMAND ----------

# day1 = """order_id,customer,city,product,amount,status,order_date
# 101,Ravi,Hyderabad,Laptop,55000,Placed,2026-12-28
# 102,Sita,Kakinada,Mobile,18000,Placed,2026-12-28
# 103,Arjun,Vizag,Headphones,2500,Placed,2026-12-28
# 104,Lakshmi,Vijayawada,Tablet,22000,Placed,2026-12-28
# 105,Kiran,Hyderabad,Keyboard,1200,Placed,2026-12-28
# 106,Meena,Guntur,Monitor,9500,Placed,2026-12-28
# """
# day2 = """order_id,customer,city,product,amount,status,order_date
# 107,Vijay,Kakinada,Mobile,21000,Placed,2026-12-29
# 108,Anil,Hyderabad,Mouse,600,Placed,2026-12-29
# 109,Divya,Vizag,Laptop,62000,Placed,2026-12-29
# 110,Suresh,Tirupati,Printer,8000,Placed,2026-12-29
# """
# day3 = """order_id,customer,city,product,amount,status,order_date
# 101,Ravi,Hyderabad,Laptop,55000,Delivered,2026-12-28
# 104,Lakshmi,Vijayawada,Tablet,22000,Delivered,2026-12-28
# 111,Priya,Rajahmundry,Mobile,16000,Placed,2026-12-30
# 112,Naresh,Hyderabad,Speaker,3500,Placed,2026-12-30
# 113,Swathi,Kakinada,Laptop,58000,Placed,2026-12-30
# """
# dbutils.fs.put("/Volumes/workspace/default/landing/orders_day1.csv", day1, True)
# dbutils.fs.put("/Volumes/workspace/default/landing/orders_day2.csv", day2, True)
# dbutils.fs.put("/Volumes/workspace/default/landing/orders_day3.csv", day3, True)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.default.orders

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE workspace.default.orders (
# MAGIC   order_id   INT,
# MAGIC   customer   STRING,
# MAGIC   city       STRING,
# MAGIC   product    STRING,
# MAGIC   amount     INT,
# MAGIC   status     STRING,
# MAGIC   order_date DATE
# MAGIC )

# COMMAND ----------

orders_schema = "order_id INT, customer STRING, city STRING, product STRING, amount INT, status STRING, order_date DATE"

day1_df = spark.read.csv("/Volumes/workspace/default/landing/orders_day1.csv", header=True, schema=orders_schema)
day1_df.write.mode("append").saveAsTable("workspace.default.orders")

day2_df = spark.read.csv("/Volumes/workspace/default/landing/orders_day2.csv", header=True, schema=orders_schema)
day2_df.write.mode("append").saveAsTable("workspace.default.orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 10 orders, all Placed. Versions so far: 0 (create), 1 (day 1), 2 (day 2).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: The day 3 file
# MAGIC
# MAGIC Read it and look carefully before doing anything.

# COMMAND ----------

day3_df = spark.read.csv("/Volumes/workspace/default/landing/orders_day3.csv", header=True, schema=orders_schema)

display(day3_df)

# COMMAND ----------

# MAGIC %md
# MAGIC 5 rows, but two different kinds:
# MAGIC
# MAGIC - **111, 112, 113** are new orders. They are not in our table.
# MAGIC - **101 and 104** are already in our table. The shop is telling us their status changed to Delivered.
# MAGIC
# MAGIC This is how real files look. A daily file is rarely "only new rows".

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: The wrong way, append
# MAGIC
# MAGIC Let us do what we did for day 1 and day 2, and see what goes wrong.

# COMMAND ----------

day3_df.write.mode("append").saveAsTable("workspace.default.orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 15 rows. Look at order 101 and order 104: each is there **twice**, once Placed and once Delivered.
# MAGIC
# MAGIC Let us prove it with what we know from PySpark: count rows per order_id and keep those with more than one.

# COMMAND ----------

from pyspark.sql import functions as F

display(
    spark.table("workspace.default.orders")
    .groupBy("order_id")
    .count()
    .filter(F.col("count") > 1)
)

# COMMAND ----------

# MAGIC %md
# MAGIC Why this is serious: total sales is now too high, because 55000 and 22000 are counted twice. A report built on this table is wrong.
# MAGIC
# MAGIC Append only knows "add rows". It cannot say "this row already exists, change it".

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Undo with RESTORE
# MAGIC
# MAGIC Yesterday's lesson saves us. The bad append was version 3, so we go back to version 2.
# MAGIC
# MAGIC (Check DESCRIBE HISTORY if your numbers are different.)

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE workspace.default.orders TO VERSION AS OF 2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS row_count FROM workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC Back to 10 clean rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: The right way, MERGE
# MAGIC
# MAGIC MERGE compares the new data with the table, row by row, using a key. Here the key is `order_id`.
# MAGIC
# MAGIC - If the order **is already** in the table → **update** it
# MAGIC - If the order **is not** in the table → **insert** it
# MAGIC
# MAGIC People call this an **upsert**: update + insert.
# MAGIC
# MAGIC Think of a hotel reception with a guest register. A guest who is already in the register: update their room. A new guest: add a new line. Nobody is written twice.
# MAGIC
# MAGIC First, one small step. MERGE is a SQL command, and SQL cannot see a Python DataFrame. So we give the DataFrame a name that SQL can use. This is called a temporary view.

# COMMAND ----------

day3_df.createOrReplaceTempView("day3_orders")

# COMMAND ----------

# MAGIC %md
# MAGIC Now the MERGE. Read it like a sentence:
# MAGIC
# MAGIC - `MERGE INTO` the table we want to change (we call it `t`, the target)
# MAGIC - `USING` the new data (we call it `s`, the source)
# MAGIC - `ON` how to match them
# MAGIC - `WHEN MATCHED` what to do if found
# MAGIC - `WHEN NOT MATCHED` what to do if not found

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.default.orders AS t
# MAGIC USING day3_orders AS s
# MAGIC ON t.order_id = s.order_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %md
# MAGIC The output already tells the story: rows updated and rows inserted. Now look at the table.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 13 rows. 101 and 104 are there once, as Delivered. 111, 112, 113 are added. No duplicates.
# MAGIC
# MAGIC `UPDATE SET *` means "copy all columns from the new row". `INSERT *` means "insert all columns". We can also name single columns, for example `UPDATE SET t.status = s.status`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Read the history
# MAGIC
# MAGIC Find the MERGE row and open `operationMetrics`. Look for the number of rows **inserted** (3) and **updated** (2).
# MAGIC
# MAGIC At work this is how we answer "what did last night's load do?"

# COMMAND ----------

display(
    spark.sql("DESCRIBE HISTORY workspace.default.orders")
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy("version")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Run the MERGE again
# MAGIC
# MAGIC In real projects jobs fail halfway and get run again. Sometimes the same file is sent twice. What happens if the same MERGE runs a second time?

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.default.orders AS t
# MAGIC USING day3_orders AS s
# MAGIC ON t.order_id = s.order_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS row_count FROM workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC Still 13 rows. This time all 5 orders were found in the table, so all 5 were "updated" with the same values and nothing was inserted. The data did not change.
# MAGIC
# MAGIC Compare with append: running the append twice gave us duplicates. **MERGE is safe to re-run.** That is the main reason teams use it for daily loads.
# MAGIC
# MAGIC One improvement used at work: update only when something really changed. Add a condition after `WHEN MATCHED`.

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.default.orders AS t
# MAGIC USING day3_orders AS s
# MAGIC ON t.order_id = s.order_id
# MAGIC WHEN MATCHED AND t.status <> s.status THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %md
# MAGIC Now the output shows 0 updated and 0 inserted: there was nothing to do, so nothing was touched.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: Many small files, and OPTIMIZE
# MAGIC
# MAGIC ### The problem
# MAGIC
# MAGIC Every insert writes at least one new data file. A table that gets small inserts all day ends up with thousands of tiny files.
# MAGIC
# MAGIC Reading 1,000 tiny files is much slower than reading 1 big file with the same rows. It is like carrying your shopping in 50 small carry bags instead of one suitcase: the same things, but far more trips.
# MAGIC
# MAGIC Let us create the problem. Six walk-in customers, six separate inserts.

# COMMAND ----------

for order_id in range(201, 207):
    spark.sql(f"""
        INSERT INTO workspace.default.orders
        VALUES ({order_id}, 'Walk-in', 'Kakinada', 'Charger', 500, 'Placed', DATE'2026-12-31')
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC Only 19 rows in the table. But look at `numFiles`.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC Several files for 19 rows. Note the number.
# MAGIC
# MAGIC ### The fix
# MAGIC
# MAGIC `OPTIMIZE` takes the small files and repacks the same rows into fewer, bigger files. The data does not change at all, only how it is packed.

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC In the output, open `metrics`: `numFilesAdded` and `numFilesRemoved`. Now check `numFiles` again.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.default.orders

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS row_count FROM workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC Fewer files, the same 19 rows.
# MAGIC
# MAGIC ### OPTIMIZE and VACUUM work as a pair
# MAGIC
# MAGIC OPTIMIZE is also a transaction, so it is a new version in the history. And like every change, it does **not** delete the old small files. They stay, so that time travel to older versions still works.
# MAGIC
# MAGIC | Command | What it does |
# MAGIC |---|---|
# MAGIC | OPTIMIZE | Repacks small files into big ones. Old small files become "not used". |
# MAGIC | VACUUM | Deletes the "not used" files after the retention period (7 days). |
# MAGIC
# MAGIC On managed tables Databricks can run both for us automatically. We still need to know them, because interviewers ask and because not every table is managed.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 8: Deletion vectors, how a DELETE really works
# MAGIC
# MAGIC After OPTIMIZE our rows sit together in one file. Now we delete one order.
# MAGIC
# MAGIC **The old way:** to remove one row, Delta rewrites the whole file without that row. For a file with a million rows, that is a lot of work for one row.
# MAGIC
# MAGIC **With deletion vectors:** Delta leaves the file as it is and writes a tiny note next to it: "in this file, ignore row number 12". Anyone reading the table skips that row.
# MAGIC
# MAGIC Like a teacher's attendance register: when a student leaves the school, the teacher does not rewrite the whole register. She strikes through one name.
# MAGIC
# MAGIC First we make sure the feature is on for our table. (In many workspaces it is already on for new tables.)

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.default.orders SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM workspace.default.orders WHERE order_id = 113

# COMMAND ----------

# MAGIC %md
# MAGIC Open `operationMetrics` for the DELETE row (the latest version). Look for:
# MAGIC
# MAGIC - `numDeletionVectorsAdded`: 1, the "ignore this row" note
# MAGIC - `numAddedFiles` and `numRemovedFiles`: 0, so no data file was rewritten

# COMMAND ----------

display(
    spark.sql("DESCRIBE HISTORY workspace.default.orders")
    .select("version", "operation", "operationMetrics")
    .orderBy(F.col("version").desc())
    .limit(3)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) AS row_count FROM workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC 18 rows. The order is gone for everyone who reads the table, but the file itself was not touched.
# MAGIC
# MAGIC The same trick is used by UPDATE and MERGE. That is all we need to know for now: **deletion vectors make deletes and updates faster by marking rows instead of rewriting files.**

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ## The whole story of our table
# MAGIC
# MAGIC One last look at the history. Every step of today's class is here, in order.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## Try it yourself
# MAGIC
# MAGIC 1. Make a small DataFrame with two rows: order 102 with status `Delivered`, and a new order 114 of your own. Name it as a temp view and MERGE it into the table. How many rows were updated and inserted?
# MAGIC 2. Change the MERGE so that it updates **only** the `status` column, not all columns.
# MAGIC 3. Insert five more single orders with a loop, check `numFiles`, run OPTIMIZE, and check again.
# MAGIC 4. Read the table as it was just before your first MERGE, using `VERSION AS OF`. How many rows?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remember
# MAGIC
# MAGIC - Append only adds rows. If the file has rows we already hold, we get duplicates
# MAGIC - **MERGE** = match on a key; update if found, insert if not (upsert). Safe to re-run
# MAGIC - `operationMetrics` in the history shows how many rows were inserted and updated
# MAGIC - Many small inserts make many small files, and small files make reads slow
# MAGIC - **OPTIMIZE** repacks small files into bigger ones; **VACUUM** later removes the old ones
# MAGIC - **Deletion vectors** mark rows as removed instead of rewriting the file

