from pyspark.sql import SparkSession
import os
import sys
from etl import read_data, clean_data, enrich_data, calculate_kpis

# Ensure we can import modules from src if running from root
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

INPUT_FILE = "data/raw/sales_data.csv"
OUTPUT_DIR = "data/output"

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("Blend360_Assignment3_ETL") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print("Starting ETL Pipeline...")
    
    # 1. Read Data
    print(f"Reading data from {INPUT_FILE}...")
    df_raw = read_data(spark, INPUT_FILE)
    
    # 2. Clean Data
    print("Cleaning data...")
    df_cleaned = clean_data(df_raw)
    
    # 3. Enrich Data
    print("Enriching data...")
    df_enriched = enrich_data(df_cleaned)
    
    # Cache enriched data as it's used for multiple KPIs
    df_enriched.cache()
    
    # 4. Calculate KPIs
    print("Calculating KPIs...")
    kpis = calculate_kpis(df_enriched)
    
    # 5. Write Results
    print(f"Writing results to {OUTPUT_DIR}...")
    for kpi_name, kpi_df in kpis.items():
        output_path = os.path.join(OUTPUT_DIR, kpi_name)
        print(f"  Writing {kpi_name} to {output_path}...")
        kpi_df.write.mode("overwrite").parquet(output_path)
        
        # Show preview
        print(f"  Preview for {kpi_name}:")
        kpi_df.show(5, truncate=False)
        
    print("ETL Pipeline Completed Successfully.")
    spark.stop()

if __name__ == "__main__":
    main()
