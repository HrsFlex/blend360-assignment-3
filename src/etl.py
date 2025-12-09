from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, month, year, sum as _sum, count, countDistinct, desc, when, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, DateType

def read_data(spark, file_path):
    """
    Reads CSV data with schema enforcement.
    """
    schema = StructType([
        StructField("OrderID", StringType(), True),
        StructField("OrderDate", StringType(), True), 
        StructField("CustomerID", StringType(), True),
        StructField("Product", StringType(), True),
        StructField("Category", StringType(), True),
        StructField("Region", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("UnitPrice", DoubleType(), True),
        StructField("Cost", DoubleType(), True),
        StructField("Discount", DoubleType(), True)
    ])
    
    df = spark.read.option("header", "true") \
        .schema(schema) \
        .csv(file_path)
    
    return df

def clean_data(df):
    """
    Cleans the dataframe: removes duplicates, handles nulls, casts types.
    """
    # Remove duplicates based on OrderID
    df_cleaned = df.dropDuplicates(["OrderID"])
    
    # Handle missing values
    # Fill missing Region with "Unknown"
    df_cleaned = df_cleaned.fillna({"Region": "Unknown"})
    
    # Cast OrderDate to DateType
    df_cleaned = df_cleaned.withColumn("OrderDate", to_date(col("OrderDate"), "yyyy-MM-dd"))
    
    # Filter out rows where critical fields are null (e.g., OrderID, OrderDate)
    df_cleaned = df_cleaned.filter(col("OrderID").isNotNull() & col("OrderDate").isNotNull())
    
    return df_cleaned

def enrich_data(df):
    """
    Adds derived columns: Month, Year, TotalRevenue, TotalCost.
    """
    df_enriched = df.withColumn("Month", month(col("OrderDate"))) \
                    .withColumn("Year", year(col("OrderDate"))) \
                    .withColumn("TotalRevenue", col("Quantity") * col("UnitPrice")) \
                    .withColumn("TotalCost", col("Quantity") * col("Cost"))
    
    return df_enriched

def calculate_kpis(df):
    """
    Calculates the required KPIs.
    Returns a dictionary of DataFrames for each KPI.
    """
    kpis = {}
    
    # 1. Monthly Revenue
    kpis["monthly_revenue"] = df.groupBy("Year", "Month") \
        .agg(_sum("TotalRevenue").alias("MonthlyRevenue")) \
        .orderBy("Year", "Month")
        
    # 2. Profit Margin (%)
    # Margin = (Revenue - Cost) / Revenue * 100
    
    kpis["profit_margin"] = df.groupBy("Year", "Month") \
        .agg(
            _sum("TotalRevenue").alias("Revenue"),
            _sum("TotalCost").alias("Cost")
        ) \
        .withColumn("ProfitMargin", ((col("Revenue") - col("Cost")) / col("Revenue")) * 100) \
        .select("Year", "Month", "ProfitMargin") \
        .orderBy("Year", "Month")
        
    # 3. Region-wise Sales
    kpis["region_sales"] = df.groupBy("Region") \
        .agg(_sum("TotalRevenue").alias("RegionSales")) \
        .orderBy(desc("RegionSales"))
        
    # 4. Average Order Value (AOV)
    # Total Revenue / Total Orders
    total_revenue = df.agg(_sum("TotalRevenue")).collect()[0][0]
    total_orders = df.select("OrderID").distinct().count()
    
    # Create a simple DF for AOV
    aov_value = total_revenue / total_orders if total_orders > 0 else 0.0
    kpis["aov"] = df.sparkSession.createDataFrame([(aov_value,)], ["AverageOrderValue"])
    
    # 5. Top Performing Categories
    kpis["top_categories"] = df.groupBy("Category") \
        .agg(_sum("TotalRevenue").alias("CategoryRevenue")) \
        .orderBy(desc("CategoryRevenue"))
        
    return kpis
