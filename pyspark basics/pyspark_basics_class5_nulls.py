# Databricks notebook source
# MAGIC %md
# MAGIC # PySpark basics, class 5: handling nulls
# MAGIC **Null means "we do not know the value".** The value is missing.
# MAGIC - Null is **not** zero. A bonus of 0 means "no bonus". A null bonus means "we do not know the bonus".
# MAGIC - Null is **not** an empty text. `""` is a text with nothing in it. Null is no value at all.
# MAGIC
# MAGIC Real data always has nulls, and they quietly give wrong answers if we ignore them.

# COMMAND ----------

import pyspark.sql.functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Our data
# MAGIC In Python a missing value is written as `None`. Spark shows it as `null`.
# MAGIC
# MAGIC Because some values are missing, we also tell Spark the type of each column (the text after `data`).
# MAGIC
# MAGIC Notice Meena's city: it is an empty text `""`, not a null. We will come back to that.

# COMMAND ----------

data = [
    {"emp_id": 1, "name": "Ravi",   "dept": "IT",      "city": "Hyderabad", "salary": 60000, "bonus": 5000},
    {"emp_id": 2, "name": "Sita",   "dept": "HR",      "city": None,        "salary": 45000, "bonus": None},
    {"emp_id": 3, "name": "Kiran",  "dept": "IT",      "city": "Bengaluru", "salary": None,  "bonus": 7000},
    {"emp_id": 4, "name": "Anjali", "dept": None,      "city": "Hyderabad", "salary": 55000, "bonus": None},
    {"emp_id": 5, "name": "Suresh", "dept": "HR",      "city": "Hyderabad", "salary": 40000, "bonus": 2000},
    {"emp_id": 6, "name": "Meena",  "dept": "IT",      "city": "",          "salary": 82000, "bonus": 8000},
    {"emp_id": 7, "name": "Arjun",  "dept": "Finance", "city": None,        "salary": None,  "bonus": None},
]

df = spark.createDataFrame(
    data,
    "emp_id int, name string, dept string, city string, salary int, bonus int",
)

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Finding nulls: isNull and isNotNull

# COMMAND ----------

# Employees whose bonus is missing
display(df.filter(F.col("bonus").isNull()))

# COMMAND ----------

# Employees whose bonus is known
display(df.filter(F.col("bonus").isNotNull()))

# COMMAND ----------

# Missing salary OR missing city
display(df.filter(F.col("salary").isNull() | F.col("city").isNull()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The trap: `== None` does not work
# MAGIC This looks correct but returns **no rows**.
# MAGIC Null means "unknown", and Spark cannot say whether an unknown value equals anything. So the answer is never true.
# MAGIC **Always use `isNull()` and `isNotNull()`.**

# COMMAND ----------

display(df.filter(F.col("bonus") == None))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Counting nulls
# MAGIC `count("*")` counts rows. `count("column")` counts only the rows where that column has a value.
# MAGIC The difference is the number of nulls.

# COMMAND ----------

display(
    df.agg(
        F.count("*").alias("total_rows"),
        F.count("salary").alias("salary_filled"),
        F.count("bonus").alias("bonus_filled"),
        F.count("city").alias("city_filled"),
    )
)

# COMMAND ----------

# Number of nulls in each column
display(
    df.agg(
        F.sum(F.when(F.col("dept").isNull(), 1).otherwise(0)).alias("dept_nulls"),
        F.sum(F.when(F.col("city").isNull(), 1).otherwise(0)).alias("city_nulls"),
        F.sum(F.when(F.col("salary").isNull(), 1).otherwise(0)).alias("salary_nulls"),
        F.sum(F.when(F.col("bonus").isNull(), 1).otherwise(0)).alias("bonus_nulls"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Nulls in calculations: anything + null = null
# MAGIC Sita has a salary but no bonus. Her total becomes null, even though we know her salary.

# COMMAND ----------

display(
    df.select("name", "salary", "bonus")
      .withColumn("total_pay", F.col("salary") + F.col("bonus"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Nulls in filters: the row silently disappears
# MAGIC "Everyone who is not in IT" should include Anjali, whose dept is unknown. But she is missing from the result.
# MAGIC A comparison with null is never true, so the row is dropped without any warning.

# COMMAND ----------

display(df.filter(F.col("dept") != "IT"))

# COMMAND ----------

# To keep the unknown ones, ask for them clearly
display(df.filter((F.col("dept") != "IT") | F.col("dept").isNull()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Nulls in aggregations: they are skipped
# MAGIC `sum`, `avg`, `min`, `max` and `count("column")` ignore nulls.
# MAGIC The average salary below is the total divided by **5** (the known salaries), not by 7.

# COMMAND ----------

display(
    df.agg(
        F.sum("salary").alias("total_salary"),
        F.count("salary").alias("salaries_counted"),
        F.avg("salary").alias("avg_salary"),
    )
)

# COMMAND ----------

# In groupBy, null becomes its own group
display(df.groupBy("dept").agg(F.count("*").alias("employees")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Replacing nulls: fillna
# MAGIC `fillna` puts a value of your choice in place of null.
# MAGIC - A number fills only number columns.
# MAGIC - A text fills only text columns.

# COMMAND ----------

# Every null in a number column becomes 0
display(df.fillna(0))

# COMMAND ----------

# Every null in a text column becomes "Unknown"
display(df.fillna("Unknown"))

# COMMAND ----------

# Only the bonus column
display(df.fillna(0, subset=["bonus"]))

# COMMAND ----------

# A different value for each column
display(df.fillna({"dept": "Not assigned", "city": "Unknown", "bonus": 0}))

# COMMAND ----------

# MAGIC %md
# MAGIC **Think before you fill.** A missing bonus as 0 is reasonable. A missing salary as 0 is wrong:
# MAGIC it would pull the average salary down, as if those people earn nothing.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. coalesce: take the first value that is not null
# MAGIC `coalesce(a, b, c)` checks from left to right and returns the first one that has a value.
# MAGIC Unlike `fillna`, it works inside a calculation and leaves the original column untouched.

# COMMAND ----------

# Treat a missing bonus as 0 only for this calculation
display(
    df.select("name", "salary", "bonus")
      .withColumn("total_pay", F.col("salary") + F.coalesce(F.col("bonus"), F.lit(0)))
)

# COMMAND ----------

# Show "Unknown" where the city is missing
display(df.select("name", "city", F.coalesce(F.col("city"), F.lit("Unknown")).alias("city_clean")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Removing rows with nulls: dropna

# COMMAND ----------

# Drop a row if ANY column is null. Only the fully filled rows remain.
display(df.dropna())

# COMMAND ----------

# Drop a row only if salary is null
display(df.dropna(subset=["salary"]))

# COMMAND ----------

# Drop a row only if salary AND bonus are both null
display(df.dropna(how="all", subset=["salary", "bonus"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Empty text is not null
# MAGIC Meena's city is `""`. `isNull` does not catch it, and `fillna` does not fill it.

# COMMAND ----------

# Meena is not in this result
display(df.filter(F.col("city").isNull()))

# COMMAND ----------

# First turn empty text into a real null, then all the null tools work
df_fixed = df.withColumn(
    "city",
    F.when(F.trim(F.col("city")) == "", None).otherwise(F.col("city"))
)

display(df_fixed.fillna({"city": "Unknown"}))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Sorting with nulls
# MAGIC In a low-to-high sort, nulls come first. In a high-to-low sort, they come last.
# MAGIC You can choose where they go.

# COMMAND ----------

# Default: nulls first
display(df.orderBy(F.col("salary").asc()))

# COMMAND ----------

# Low to high, nulls at the end
display(df.orderBy(F.col("salary").asc_nulls_last()))

# COMMAND ----------

# High to low, nulls at the top
display(df.orderBy(F.col("salary").desc_nulls_first()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. A label for missing values: when + isNull

# COMMAND ----------

display(
    df.select("name", "salary")
      .withColumn(
          "salary_status",
          F.when(F.col("salary").isNull(), "Missing").otherwise("Available")
      )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. All together
# MAGIC Clean the data step by step: fix the empty text, remove rows with no salary,
# MAGIC give names to the unknown dept and city, and calculate the total pay safely.

# COMMAND ----------

clean = (
    df.withColumn("city", F.when(F.trim(F.col("city")) == "", None).otherwise(F.col("city")))
      .dropna(subset=["salary"])
      .fillna({"dept": "Not assigned", "city": "Unknown"})
      .withColumn("total_pay", F.col("salary") + F.coalesce(F.col("bonus"), F.lit(0)))
)

display(clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Things to remember
# MAGIC 1. Null means "unknown". It is not 0 and not empty text.
# MAGIC 2. Check with `isNull()` / `isNotNull()`, never with `== None`.
# MAGIC 3. Any calculation with a null gives null.
# MAGIC 4. A filter silently drops rows where the compared value is null.
# MAGIC 5. Aggregations skip nulls.
# MAGIC 6. `fillna` replaces, `coalesce` picks the first known value, `dropna` removes rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Try it yourself
# MAGIC 1. Show the employees whose dept is known and whose city is missing.
# MAGIC 2. Count how many employees have a known salary.
# MAGIC 3. Show every employee with their bonus, and 0 where the bonus is missing.
# MAGIC 4. Show the employees who are not in HR, including those with no dept.
# MAGIC 5. Remove the rows where the city is missing or empty.
# MAGIC 6. Find the average bonus twice: once skipping the missing ones, once treating them as 0. Why are the two answers different?
