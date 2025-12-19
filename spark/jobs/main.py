import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

def main(file_path):
    """
    Reads a JSON payload, processes it, and upserts it into a Hudi table.
    """
    spark = SparkSession.builder \
        .appName("Hudi Upsert Job") \
        .getOrCreate()

    print(f"Starting Hudi upsert for file: {file_path}")

    # Define schema to handle nested JSON
    context_schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("domain", StringType(), True),
    ])
    
    schema = StructType([
        StructField("context", context_schema, True),
    ])

    # Read the raw JSON file
    df = spark.read.text(file_path)

    # The file contains a single JSON object per file, so we need to parse it
    # We select the first line, as there is only one
    json_string = df.select("value").first()[0]
    
    # Create a new DataFrame from the JSON string
    df = spark.read.json(spark.sparkContext.parallelize([json_string]), schema=schema)

    # Filter out rows where the record key is null
    df = df.filter(col("context.transaction_id").isNotNull())

    hudi_table_name = "search_events"
    hudi_table_path = f"s3a://hudi-mor/{hudi_table_name}"

    hudi_options = {
        'hoodie.table.name': hudi_table_name,
        'hoodie.datasource.write.table.type': 'MERGE_ON_READ',
        'hoodie.datasource.write.operation': 'upsert',
        'hoodie.datasource.write.recordkey.field': 'context.transaction_id',
        'hoodie.datasource.write.precombine.field': 'context.timestamp',
        'hoodie.datasource.write.partitionpath.field': 'context.domain',
        'hoodie.upsert.shuffle.parallelism': 2,
        'hoodie.insert.shuffle.parallelism': 2,
    }

    print("Writing DataFrame to Hudi table...")
    df.write.format("hudi"). \
        options(**hudi_options). \
        mode("append"). \
        save(hudi_table_path)

    print(f"Successfully upserted data to {hudi_table_path}")
    
    # Optional: Show the data that was just written
    print("Content of the upserted DataFrame:")
    df.show(truncate=False)

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: main.py <file_path>", file=sys.stderr)
        sys.exit(-1)
    
    input_file_path = sys.argv[1]
    main(input_file_path)