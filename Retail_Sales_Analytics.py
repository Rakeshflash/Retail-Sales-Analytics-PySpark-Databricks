# Databricks notebook source
df = spark.read.csv(
    "/Volumes/workspace/default/retail_volume/retail_sales_dataset.csv",
    header=True,
    inferSchema=True
)

display(df)


# COMMAND ----------

# Total number of records
print("Total Records:", df.count())

# Total number of columns
print("Total Columns:", len(df.columns))

# Display column names
print("Column Names:", df.columns)

# Display data types
df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col, sum

df.select([
    sum(col(c).isNull().cast("int")).alias(c)
    for c in df.columns
]).show()

# COMMAND ----------

print("Total Records:", df.count())
print("Duplicate Records:", df.count() - df.dropDuplicates().count())

# COMMAND ----------

display(df.describe())

# COMMAND ----------

# Replace spaces with underscores
for old_name in df.columns:
    new_name = old_name.replace(" ", "_")
    df = df.withColumnRenamed(old_name, new_name)

# Display updated columns
print(df.columns)

display(df)

# COMMAND ----------

df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.bronze_sales")

# COMMAND ----------

bronze_df = spark.table("workspace.default.bronze_sales")

print("Total Records:", bronze_df.count())

display(bronze_df)

# COMMAND ----------

bronze_df = spark.table("workspace.default.bronze_sales")

display(bronze_df)

# COMMAND ----------

from pyspark.sql.functions import col

silver_df = bronze_df.dropDuplicates()

silver_df = silver_df.filter(
    (col("Quantity") > 0) &
    (col("Price_per_Unit") > 0) &
    (col("Total_Amount") > 0) &
    (col("Age") > 0)
)

display(silver_df)

# COMMAND ----------

silver_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.silver_sales")

# COMMAND ----------

print("Silver Records:", silver_df.count())

display(spark.table("workspace.default.silver_sales"))

# COMMAND ----------

from pyspark.sql.functions import sum, avg, count

category_sales = silver_df.groupBy("Product_Category").agg(
    sum("Total_Amount").alias("Total_Revenue"),
    sum("Quantity").alias("Total_Quantity"),
    count("Transaction_ID").alias("Total_Transactions"),
    avg("Total_Amount").alias("Average_Sales")
)

display(category_sales)

# COMMAND ----------

from pyspark.sql.functions import date_format

monthly_sales = silver_df.withColumn(
    "Month", date_format("Date", "yyyy-MM")
).groupBy("Month").agg(
    sum("Total_Amount").alias("Monthly_Revenue")
).orderBy("Month")

display(monthly_sales)

# COMMAND ----------

gender_sales = silver_df.groupBy("Gender").agg(
    sum("Total_Amount").alias("Total_Revenue"),
    count("Transaction_ID").alias("Transactions")
)

display(gender_sales)

# COMMAND ----------

category_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_category_sales")

monthly_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_monthly_sales")

gender_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_gender_sales")

# COMMAND ----------

display(spark.table("workspace.default.gold_category_sales"))

# COMMAND ----------

category_sales.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.default.gold_category_sales")

# COMMAND ----------

from pyspark.sql.functions import date_format, sum

monthly_sales = silver_df.withColumn(
    "Month", date_format("Date", "yyyy-MM")
).groupBy("Month").agg(
    sum("Total_Amount").alias("Monthly_Revenue")
).orderBy("Month")

display(monthly_sales)

# COMMAND ----------

from pyspark.sql.functions import sum, count

gender_sales = silver_df.groupBy("Gender").agg(
    sum("Total_Amount").alias("Total_Revenue"),
    count("Transaction_ID").alias("Transactions")
)

display(gender_sales)

# COMMAND ----------

from pyspark.sql.functions import sum, countDistinct, avg

sales_kpi = silver_df.agg(
    sum("Total_Amount").alias("Total_Revenue"),
    countDistinct("Transaction_ID").alias("Total_Transactions"),
    countDistinct("Customer_ID").alias("Total_Customers"),
    sum("Quantity").alias("Total_Quantity"),
    avg("Total_Amount").alias("Average_Order_Value")
)

display(sales_kpi)

# COMMAND ----------

from pyspark.sql.functions import sum, countDistinct, avg

sales_kpi = silver_df.agg(
    sum("Total_Amount").alias("Total_Revenue"),
    countDistinct("Transaction_ID").alias("Total_Transactions"),
    countDistinct("Customer_ID").alias("Total_Customers"),
    sum("Quantity").alias("Total_Quantity"),
    avg("Total_Amount").alias("Average_Order_Value")
)

display(sales_kpi)