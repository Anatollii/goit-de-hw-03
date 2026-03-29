from pyspark.sql import SparkSession

### 1

spark = SparkSession.builder \
    .appName("goit-de-hw-03") \
    .getOrCreate()

users_df = spark.read.csv("users.csv", header=True, inferSchema=True)
products_df = spark.read.csv("products.csv", header=True, inferSchema=True)
purchases_df = spark.read.csv("purchases.csv", header=True, inferSchema=True)

users_df.printSchema()
products_df.printSchema()
purchases_df.printSchema()

users_df.show()
products_df.show()
purchases_df.show()


### 2

users_clean_df = users_df.dropna()
products_clean_df = products_df.dropna()
purchases_clean_df = purchases_df.dropna()

print(f"Users before: {users_df.count()}")
print(f"Users after: {users_clean_df.count()}")

print(f"Products before: {purchases_df.count()}")
print(f"Products after: {purchases_clean_df.count()}")

print(f"Purchases before: {purchases_df.count()}")
print(f"Purchases after: {purchases_clean_df.count()}")

### 3
from pyspark.sql.functions import col, sum, round

category_sales_df = purchases_clean_df.join(
    products_clean_df,
    on="product_id",
    how="inner"
).withColumn(
    "total_amount",
    col("quantity") * col("price")
).groupBy(
    "category"
).agg(
    round(sum("total_amount"), 2).alias("total_sales")
)
category_sales_df.show()

### 4
from pyspark.sql.functions import col, sum, round
category_sales_18_25_df = users_clean_df.filter(
    (col("age") >= 18) & (col("age") <= 25)
).join(
    purchases_clean_df,
    on="user_id",
    how="inner"
).join(
    products_clean_df,
    on="product_id",
    how="inner"
).withColumn(
    "total_amount",
    col("quantity") * col("price")
).groupBy(
    "category"
).agg(
    round(sum("total_amount"), 2).alias("total_sales_age_18_25")
)
category_sales_18_25_df.show()

### 5
from pyspark.sql.functions import col, round, sum

total_sales_18_25 = category_sales_18_25_df.agg(
    sum("total_sales_age_18_25").alias("all_total_sales")
).collect()[0]["all_total_sales"]

category_share_18_25_df = category_sales_18_25_df.withColumn(
    "share_percent",
    round((col("total_sales_age_18_25") / total_sales_18_25) * 100, 2)
)
category_share_18_25_df.show()

### 6

top_3_categories_df = category_share_18_25_df.orderBy(
    col("share_percent").desc()
).limit(3)

top_3_categories_df.show()