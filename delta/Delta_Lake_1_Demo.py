# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake 1: tables that remember
# MAGIC
# MAGIC **Class of 29 Dec · runs on Databricks Free Edition (serverless)**
# MAGIC
# MAGIC What we do today:
# MAGIC
# MAGIC 1. Create our first table
# MAGIC 2. Look inside a Delta table's folder (the diary)
# MAGIC 3. Add more rows
# MAGIC 4. Try to push wrong data (the table says no)
# MAGIC 5. Add a new column on purpose
# MAGIC 6. Make a mistake
# MAGIC 7. Travel back in time and undo the mistake
# MAGIC 8. Ask the table about itself
# MAGIC
# MAGIC Our table name all through the class: `workspace.default.employees`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 0: Start clean
# MAGIC Run this first. It removes the table if it is left over from an earlier run, so everybody starts from the same place.

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 1: Create our first table
# MAGIC Same kind of data as our PySpark classes: a list of dicts, turned into a DataFrame.

# COMMAND ----------

data = [
    {"emp_id": 1, "name": "Ravi",   "dept": "IT",    "salary": 60000},
    {"emp_id": 2, "name": "Sita",   "dept": "HR",    "salary": 45000},
    {"emp_id": 3, "name": "Arjun",  "dept": "IT",    "salary": 75000},
    {"emp_id": 4, "name": "Lakshmi","dept": "Sales", "salary": 50000},
    {"emp_id": 5, "name": "Kiran",  "dept": "Sales", "salary": 52000},
]

df = spark.createDataFrame(data)
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC Until now, a DataFrame like this disappeared when we closed the notebook.
# MAGIC
# MAGIC One line saves it as a table. On Databricks every table is a **Delta** table unless we say otherwise.

# COMMAND ----------

df.write.saveAsTable("workspace.default.employees")

# COMMAND ----------

# MAGIC %md
# MAGIC Read it back. Two ways, same table.

# COMMAND ----------

# Way 1: Python
display(spark.table("workspace.default.employees"))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Way 2: SQL
# MAGIC SELECT * FROM workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC Our first look at the diary. One row = one version. Right now there is only **version 0**.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 2: Look inside a Delta table's folder
# MAGIC
# MAGIC For a normal table, Databricks keeps the folder hidden from us. So only to **see** the files, we save a second copy of the same data into a folder we are allowed to open (a volume).
# MAGIC
# MAGIC This part is only for looking. If it gives an error in your workspace, skip it; the slide has the same picture.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.default.delta_class

# COMMAND ----------

folder = "/Volumes/workspace/default/delta_class/employees_files"

df.write.format("delta").mode("overwrite").save(folder)

display(dbutils.fs.ls(folder))

# COMMAND ----------

# MAGIC %md
# MAGIC We see two kinds of things:
# MAGIC - `.parquet` files: the data
# MAGIC - `_delta_log`: the diary
# MAGIC
# MAGIC Open the diary folder.

# COMMAND ----------

display(dbutils.fs.ls(folder + "/_delta_log"))

# COMMAND ----------

# MAGIC %md
# MAGIC Add the same rows once more, then look at the diary again. A **new numbered file** appears: one new entry for one new change.

# COMMAND ----------

df.write.format("delta").mode("append").save(folder)

display(dbutils.fs.ls(folder + "/_delta_log"))

# COMMAND ----------

# MAGIC %md
# MAGIC Read one diary entry. It is plain text. Look for the word `add`: it names the data file that was added.

# COMMAND ----------

print(dbutils.fs.head(folder + "/_delta_log/00000000000000000001.json", 2000))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 3: Add more rows (append)
# MAGIC Back to our real table. Two new people join.

# COMMAND ----------

new_people = [
    {"emp_id": 6, "name": "Meena", "dept": "HR", "salary": 48000},
    {"emp_id": 7, "name": "Vijay", "dept": "IT", "salary": 67000},
]

new_df = spark.createDataFrame(new_people)

new_df.write.mode("append").saveAsTable("workspace.default.employees")

display(spark.table("workspace.default.employees"))

# COMMAND ----------

# MAGIC %md
# MAGIC 7 rows now. The diary has a new entry: **version 1**.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 4: Try to push wrong data (schema enforcement)
# MAGIC
# MAGIC Our table has 4 columns: `emp_id`, `name`, `dept`, `salary`.
# MAGIC
# MAGIC This new data has one extra column, `city`. What will the table do?
# MAGIC
# MAGIC First, count the rows so we can compare later.

# COMMAND ----------

spark.table("workspace.default.employees").count()

# COMMAND ----------

with_city = [
    {"emp_id": 8, "name": "Anil",  "dept": "Sales", "salary": 51000, "city": "Hyderabad"},
    {"emp_id": 9, "name": "Divya", "dept": "IT",    "salary": 72000, "city": "Kakinada"},
]

city_df = spark.createDataFrame(with_city)
display(city_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Run the next cell and **expect a red error**. That error is the lesson: read the first lines, it talks about a schema mismatch.

# COMMAND ----------

city_df.write.mode("append").saveAsTable("workspace.default.employees")

# COMMAND ----------

# MAGIC %md
# MAGIC Count again. Still 7. Not even one of the two rows went in: **all or nothing**.

# COMMAND ----------

spark.table("workspace.default.employees").count()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 5: Add the new column on purpose (schema evolution)
# MAGIC
# MAGIC Suppose the company really wants to store the city from now on. We allow it with one extra line: `mergeSchema`.

# COMMAND ----------

(city_df.write
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("workspace.default.employees"))

display(spark.table("workspace.default.employees"))

# COMMAND ----------

# MAGIC %md
# MAGIC - 9 rows, and a new `city` column
# MAGIC - The old 7 people have `null` for city. Remember: null means "not known"
# MAGIC - The diary has **version 2**

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 6: Make a mistake
# MAGIC
# MAGIC Somebody wanted to add one test row, but typed `overwrite` instead of `append`.

# COMMAND ----------

oops = [
    {"emp_id": 99, "name": "Test", "dept": "Test", "salary": 0, "city": "Nowhere"},
]

oops_df = spark.createDataFrame(oops)

oops_df.write.mode("overwrite").saveAsTable("workspace.default.employees")

display(spark.table("workspace.default.employees"))

# COMMAND ----------

# MAGIC %md
# MAGIC Only 1 row. All 9 employees are gone. With plain files this would be a very bad day.
# MAGIC
# MAGIC Look at the diary. Find the version **just before** the mistake. If you ran every cell once, the mistake is version 3 and the good one is **version 2**. If your numbers are different, use your own number in the next cells.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 7: Time travel and RESTORE
# MAGIC
# MAGIC **Time travel** = only look at an old version. The table itself does not change.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.employees VERSION AS OF 2

# COMMAND ----------

# MAGIC %md
# MAGIC Our 9 people are still there, inside version 2. We can look at any older version too.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.employees VERSION AS OF 0

# COMMAND ----------

# MAGIC %md
# MAGIC The same thing in Python:

# COMMAND ----------

old_df = spark.read.option("versionAsOf", 2).table("workspace.default.employees")
display(old_df)

# COMMAND ----------

# MAGIC %md
# MAGIC We can also ask by time instead of version number. Copy a time from the `timestamp` column of DESCRIBE HISTORY and try it:
# MAGIC
# MAGIC `SELECT * FROM workspace.default.employees TIMESTAMP AS OF '2026-12-29 10:00:00'`
# MAGIC
# MAGIC Now the real undo. **RESTORE** makes the table go back to version 2.

# COMMAND ----------

# MAGIC %sql
# MAGIC RESTORE TABLE workspace.default.employees TO VERSION AS OF 2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC All 9 people are back.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part 8: Ask the table about itself
# MAGIC
# MAGIC **DESCRIBE HISTORY**: what happened to this table? Notice the RESTORE is also written as a new version. Even our mistake stays on record.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC **DESCRIBE DETAIL**: what is this table right now? Look at `format`, `location`, `numFiles` and `sizeInBytes`.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.default.employees

# COMMAND ----------

# MAGIC %md
# MAGIC ## Try it yourself
# MAGIC
# MAGIC 1. Append one more employee of your own (with a city). Which version number did it get?
# MAGIC 2. Look at the table as it was at version 1. How many rows and how many columns?
# MAGIC 3. Try to append a row where `salary` is the text `"fifty thousand"`. What does the table say?
# MAGIC 4. Restore the table to version 0. Then check DESCRIBE HISTORY: how many versions are there now?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remember
# MAGIC
# MAGIC - A Delta table = data files (Parquet) + a diary (`_delta_log`, the transaction log)
# MAGIC - Every change is a new version in the diary
# MAGIC - ACID: all or nothing, rules hold, no stepping on each other, saved means saved
# MAGIC - Schema enforcement: wrong-shaped data is refused
# MAGIC - Schema evolution: `mergeSchema` lets a new column in, on purpose
# MAGIC - Time travel looks at the past; RESTORE goes back to it
# MAGIC - DESCRIBE HISTORY = what happened; DESCRIBE DETAIL = what it is now

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean up (optional, after class)
# MAGIC Remove the `#` marks and run, if you want to delete today's table and folder.

# COMMAND ----------

# spark.sql("DROP TABLE IF EXISTS workspace.default.employees")
# spark.sql("DROP VOLUME IF EXISTS workspace.default.delta_class")
