# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake: one table, from CSV file to VACUUM
# MAGIC
# MAGIC **Class of 30 Dec · runs on Databricks Free Edition (serverless) · managed table only**
# MAGIC
# MAGIC The story: an online shop sends us one CSV file of orders every day. We load the files into one table and then live with that table, the way it happens in a real project.
# MAGIC
# MAGIC | Part | What we do | Version it creates |
# MAGIC |---|---|---|
# MAGIC | 1 | Put the CSV files in a volume | |
# MAGIC | 2 | Create the table | 0 |
# MAGIC | 3 | Read day 1 file and insert | 1 |
# MAGIC | 4 | Read day 2 file and insert | 2 |
# MAGIC | 5 | UPDATE and DELETE | 3, 4 |
# MAGIC | 6 | A mistake | 5 |
# MAGIC | 7 | History: how many transactions? | |
# MAGIC | 8 | Read versions into DataFrames and compare | |
# MAGIC | 9 | Read a version by timestamp | |
# MAGIC | 10 | RESTORE | 6, 7 |
# MAGIC | 11 | VACUUM | |
# MAGIC
# MAGIC Table: `workspace.default.orders`. It is a **managed** table: we give only a name, never a folder. Databricks decides where the files live.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Start clean
# MAGIC Removes the table if it is left over from an earlier run.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Put the CSV files in a volume
# MAGIC
# MAGIC A **volume** is a folder inside Databricks for ordinary files (CSV, JSON, images). Tables hold rows; volumes hold files.
# MAGIC
# MAGIC First create the volume. Think of it as the "landing" place where the shop drops its daily files.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.landing

# COMMAND ----------

# MAGIC %md
# MAGIC **Now upload the two files by hand:**
# MAGIC
# MAGIC 1. Left menu → **Catalog** → `workspace` → `default` → **Volumes** → `landing`
# MAGIC 2. Click **Upload to this volume**
# MAGIC 3. Choose `orders_day1.csv` and `orders_day2.csv`
# MAGIC
# MAGIC Then run the next cell to check that both files are there.

# COMMAND ----------

display(dbutils.fs.ls("/Volumes/workspace/default/landing/"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Only if you could not upload:** remove the `#` marks in the next cell and run it. It writes the same two files into the volume for you.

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
# dbutils.fs.put("/Volumes/workspace/default/landing/orders_day1.csv", day1, True)
# dbutils.fs.put("/Volumes/workspace/default/landing/orders_day2.csv", day2, True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Create the table
# MAGIC
# MAGIC We tell Databricks the column names and types. No rows yet.
# MAGIC
# MAGIC Notice: no `LOCATION`, no folder. That is what makes it a managed table.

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

# MAGIC %md
# MAGIC Even an empty table has a diary entry. This is **version 0**.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Read the day 1 file and insert it
# MAGIC
# MAGIC A CSV file is only text, so we tell Spark what type each column is. `header=True` means the first line holds the column names.

# COMMAND ----------

orders_schema = "order_id INT, customer STRING, city STRING, product STRING, amount INT, status STRING, order_date DATE"

day1_df = spark.read.csv(
    "/Volumes/workspace/default/landing/orders_day1.csv",
    header=True,
    schema=orders_schema,
)

display(day1_df)

# COMMAND ----------

# MAGIC %md
# MAGIC The DataFrame is only in memory. Now insert it into the table.

# COMMAND ----------

day1_df.write.mode("append").saveAsTable("workspace.default.orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 6 orders in the table. This insert is **version 1**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Next day, next file
# MAGIC
# MAGIC Same steps, different file. In a real project this runs every day on a schedule.

# COMMAND ----------

day2_df = spark.read.csv(
    "/Volumes/workspace/default/landing/orders_day2.csv",
    header=True,
    schema=orders_schema,
)

day2_df.write.mode("append").saveAsTable("workspace.default.orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 10 orders now. This insert is **version 2**.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: UPDATE and DELETE
# MAGIC
# MAGIC With plain CSV files we cannot change one row. With a Delta table we can, the same way as in SQL class.
# MAGIC
# MAGIC **UPDATE:** orders 101 and 102 reached the customers.

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE workspace.default.orders
# MAGIC SET status = 'Delivered'
# MAGIC WHERE order_id IN (101, 102)

# COMMAND ----------

# MAGIC %md
# MAGIC **DELETE:** order 105 was cancelled by the customer.

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM workspace.default.orders
# MAGIC WHERE order_id = 105

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 9 orders, two of them Delivered. The UPDATE is **version 3**, the DELETE is **version 4**.
# MAGIC
# MAGIC What really happened behind the scenes: Delta did **not** erase anything from the old data files. It wrote the new picture and noted in the diary "use this from now on". The old files are still sitting there. Remember this for Part 11.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: A mistake
# MAGIC
# MAGIC Someone wanted to delete one test order, but forgot to finish the WHERE condition.

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM workspace.default.orders
# MAGIC WHERE status = 'Placed'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC Only 2 orders left. 7 real orders are gone. This is **version 5**. We will fix it in Part 10.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: History. How many transactions so far?
# MAGIC
# MAGIC Every change we made is one **transaction**, and each transaction is one row in the history.
# MAGIC
# MAGIC Columns worth reading: `version`, `timestamp`, `userName`, `operation`, `operationMetrics`.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC The history is itself a table, so we can put it in a DataFrame and use everything we know from PySpark.

# COMMAND ----------

history_df = spark.sql("DESCRIBE HISTORY workspace.default.orders")

print("Number of transactions:", history_df.count())

# COMMAND ----------

# How many of each kind?
display(history_df.groupBy("operation").count())

# COMMAND ----------

# A shorter view: only the columns we care about
display(
    history_df
    .select("version", "timestamp", "operation", "operationMetrics")
    .orderBy("version")
)

# COMMAND ----------

# MAGIC %md
# MAGIC If you ran every cell once, you see 6 transactions, version 0 to version 5:
# MAGIC
# MAGIC | Version | What we did |
# MAGIC |---|---|
# MAGIC | 0 | Created the table |
# MAGIC | 1 | Inserted day 1 file |
# MAGIC | 2 | Inserted day 2 file |
# MAGIC | 3 | UPDATE to Delivered |
# MAGIC | 4 | DELETE order 105 |
# MAGIC | 5 | The mistake |
# MAGIC
# MAGIC If your version numbers are different (for example you ran a cell twice), use **your** numbers in the cells below.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 8: Read versions into DataFrames and compare
# MAGIC
# MAGIC `VERSION AS OF` reads the table as it was at that version. We keep each one in its own DataFrame.

# COMMAND ----------

v1_df = spark.sql("SELECT * FROM workspace.default.orders VERSION AS OF 1")
v2_df = spark.sql("SELECT * FROM workspace.default.orders VERSION AS OF 2")
v4_df = spark.sql("SELECT * FROM workspace.default.orders VERSION AS OF 4")
now_df = spark.table("workspace.default.orders")

print("Version 1 (after day 1 file):   ", v1_df.count(), "rows")
print("Version 2 (after day 2 file):   ", v2_df.count(), "rows")
print("Version 4 (after update, delete):", v4_df.count(), "rows")
print("Now (after the mistake):        ", now_df.count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC **Question 1: what did the day 2 file add?**
# MAGIC
# MAGIC Rows that are in version 2 but not in version 1. `exceptAll` is the same idea as `EXCEPT` from SQL class.

# COMMAND ----------

display(v2_df.exceptAll(v1_df))

# COMMAND ----------

# MAGIC %md
# MAGIC **Question 2: what did the UPDATE and DELETE change?**
# MAGIC
# MAGIC Rows as they were in version 2 that are no longer the same in version 4: the old look of 101 and 102, and the deleted 105.

# COMMAND ----------

display(v2_df.exceptAll(v4_df))

# COMMAND ----------

# MAGIC %md
# MAGIC And the other direction: rows in version 4 that were not there in version 2. These are 101 and 102 with their new status.

# COMMAND ----------

display(v4_df.exceptAll(v2_df))

# COMMAND ----------

# MAGIC %md
# MAGIC **Question 3: what did the mistake remove?**

# COMMAND ----------

display(v4_df.exceptAll(now_df))

# COMMAND ----------

# MAGIC %md
# MAGIC This is how it is used at work: "yesterday's report showed a different number, what changed in the table?" Read two versions, compare.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 9: Read a version by timestamp
# MAGIC
# MAGIC At work nobody remembers version numbers. People ask: "how was the table at 10 in the morning?"
# MAGIC
# MAGIC `TIMESTAMP AS OF` gives the table as it was at that moment, which means the last version saved **at or before** that time.
# MAGIC
# MAGIC First, pick the time of version 2 from the history.

# COMMAND ----------

ts_v2 = (
    history_df
    .filter("version = 2")
    .selectExpr("cast(timestamp as string)")
    .first()[0]
)

print("Version 2 was saved at:", ts_v2)

# COMMAND ----------

at_that_time_df = spark.sql(
    f"SELECT * FROM workspace.default.orders TIMESTAMP AS OF '{ts_v2}'"
)

display(at_that_time_df.orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC 10 rows, all Placed: exactly version 2.
# MAGIC
# MAGIC **Try by hand:** copy any time from the `timestamp` column of the history, paste it below in place of the sample time, remove the `--` and run.
# MAGIC
# MAGIC Two things to notice:
# MAGIC - A time between two versions gives the earlier one
# MAGIC - A time before version 0 gives an error, because the table did not exist yet

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM workspace.default.orders TIMESTAMP AS OF '2026-12-30 02:15:00'
# MAGIC SELECT 'paste your own time in the line above' AS todo

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 10: RESTORE
# MAGIC
# MAGIC Time travel only **looks**. RESTORE really **puts the table back**.
# MAGIC
# MAGIC Fix the mistake: go back to version 4, the last good one.

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE workspace.default.orders TO VERSION AS OF 4

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC 9 orders are back.
# MAGIC
# MAGIC RESTORE also works with a time. Let us go even further back, to the moment after the day 2 file, before any update or delete.

# COMMAND ----------

spark.sql(
    f"RESTORE TABLE workspace.default.orders TO TIMESTAMP AS OF '{ts_v2}'"
)

display(spark.table("workspace.default.orders").orderBy("order_id"))

# COMMAND ----------

# MAGIC %md
# MAGIC 10 orders, all Placed again.
# MAGIC
# MAGIC Now look at the history. Each RESTORE is a **new** version (6 and 7). Nothing was rubbed out, even the mistake is still on record as version 5.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 11: VACUUM
# MAGIC
# MAGIC ### Why it is needed
# MAGIC
# MAGIC Every UPDATE, DELETE and overwrite leaves old data files behind. Those old files are the reason time travel and RESTORE work. But they also take storage, and storage costs money. A table that is updated every day for a year would carry a year of old files.
# MAGIC
# MAGIC **VACUUM is the cleaner.** It permanently deletes old data files.
# MAGIC
# MAGIC ### Which files does it delete?
# MAGIC
# MAGIC A file is deleted only when **both** are true:
# MAGIC
# MAGIC 1. The current version of the table does not use it any more
# MAGIC 2. It stopped being used longer ago than the **retention period**, which is **7 days** unless we change it
# MAGIC
# MAGIC ### An example with dates
# MAGIC
# MAGIC | Date | What happens |
# MAGIC |---|---|
# MAGIC | 30 Dec | We run an UPDATE. Old file A is replaced by new file B. File A is now "not used". |
# MAGIC | 31 Dec to 6 Jan | VACUUM runs but leaves file A alone: not 7 days yet. Time travel to the old version still works. |
# MAGIC | After 6 Jan | VACUUM deletes file A for ever. |
# MAGIC | Later | Time travel or RESTORE to the version that needed file A gives an error. |
# MAGIC
# MAGIC ### What it does not touch
# MAGIC
# MAGIC - Files the current version uses. VACUUM never removes live data.
# MAGIC - The diary (`_delta_log`). That is why DESCRIBE HISTORY still lists old versions after a VACUUM, even though we can no longer open them. The diary cleans itself separately, after 30 days.
# MAGIC
# MAGIC ### The one line to remember
# MAGIC
# MAGIC **VACUUM trades history for storage.** After it runs, there is no undo beyond the retention period.

# COMMAND ----------

# MAGIC %md
# MAGIC ### See it on our table
# MAGIC
# MAGIC `numFiles` in DESCRIBE DETAIL counts only the files the **current** version uses. The older files from our updates and deletes are not counted here, but they are still in storage.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC `DRY RUN` means "show me what you **would** delete, but delete nothing". Always safe to run.
# MAGIC
# MAGIC Our old files are only a few minutes old, far less than 7 days, so expect an empty result. That is the safety net doing its job.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM workspace.default.orders DRY RUN

# COMMAND ----------

# MAGIC %md
# MAGIC The real command is the same without `DRY RUN`. Today it also deletes nothing, for the same reason. It still shows up in the history as VACUUM START and VACUUM END.

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM workspace.default.orders

# COMMAND ----------

# MAGIC %md
# MAGIC ### How the 7 days is controlled
# MAGIC
# MAGIC The retention period is a setting on the table, called `delta.deletedFileRetentionDuration`. A team that wants 30 days of time travel sets it like this:
# MAGIC
# MAGIC `ALTER TABLE workspace.default.orders SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = '30 days')`
# MAGIC
# MAGIC Longer period = more history to travel back to, but more storage to pay for.
# MAGIC
# MAGIC ### Who runs VACUUM in a real project?
# MAGIC
# MAGIC - On managed tables, Databricks can run it for us automatically in the background (this feature is called predictive optimization)
# MAGIC - Otherwise teams schedule it as a job, usually daily or weekly
# MAGIC
# MAGIC ### Interview points
# MAGIC
# MAGIC - Default retention: 7 days
# MAGIC - VACUUM deletes data files, not the transaction log
# MAGIC - After VACUUM, time travel to versions older than the retention period fails
# MAGIC - `DRY RUN` previews the files without deleting
# MAGIC - Never shorten the period carelessly: a long-running job may still be reading the old files

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optional experiment: watch VACUUM really delete
# MAGIC
# MAGIC **Run this last. It destroys the history of our practice table. Never do this on a real table.**
# MAGIC
# MAGIC To avoid waiting 7 days, we set the retention period to zero, run VACUUM, and then try to time travel. Remove the `--` marks one cell at a time.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ALTER TABLE workspace.default.orders SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 hours')
# MAGIC SELECT 'step 1: set retention to zero' AS step

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VACUUM workspace.default.orders
# MAGIC SELECT 'step 2: vacuum' AS step

# COMMAND ----------

# MAGIC %md
# MAGIC The table itself is fine: the current rows are all there.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.orders ORDER BY order_id

# COMMAND ----------

# MAGIC %md
# MAGIC But the past is gone. This should now give an error, even though DESCRIBE HISTORY still lists the version.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM workspace.default.orders VERSION AS OF 4
# MAGIC SELECT 'step 3: try to time travel' AS step

# COMMAND ----------

# MAGIC %md
# MAGIC ## Try it yourself
# MAGIC
# MAGIC 1. Run Part 0 to Part 5 again on a fresh table. Update the amount of order 104 to 20000. Which version number did it get?
# MAGIC 2. Read version 1 and the current table into two DataFrames. Which orders are in the current table but not in version 1?
# MAGIC 3. From the history, find how many rows the DELETE of order 105 removed. (Look in `operationMetrics`.)
# MAGIC 4. Restore the table to version 1. How many rows now? How many transactions in the history?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remember
# MAGIC
# MAGIC - Files land in a **volume**; rows live in a **table**
# MAGIC - Managed table = we give a name, Databricks looks after the files
# MAGIC - Every insert, update, delete and restore is one transaction = one version
# MAGIC - DESCRIBE HISTORY shows them all; it is a table we can count and group
# MAGIC - `VERSION AS OF` and `TIMESTAMP AS OF` read the past; two versions can be compared like any two DataFrames
# MAGIC - RESTORE puts the table back, and is itself a new version
# MAGIC - VACUUM deletes old files after the retention period (7 days) and with them the ability to go back that far
