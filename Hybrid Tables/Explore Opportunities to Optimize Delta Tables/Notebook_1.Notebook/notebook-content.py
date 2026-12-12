# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6bff0765-0ffd-4c03-be0e-eb908c63053d",
# META       "default_lakehouse_name": "AdventureWorksDB",
# META       "default_lakehouse_workspace_id": "5bb7e532-b8dc-4144-986f-8d0e5112c4ee",
# META       "known_lakehouses": [
# META         {
# META           "id": "6bff0765-0ffd-4c03-be0e-eb908c63053d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.functions import col
import time

# Initialize Spark session (automatically available in a Fabric notebook)
spark = SparkSession.builder.appName("DeltaLakehouseAnalyzer").getOrCreate()

# Global list to store the analysis results
analysis_results = []
results_schema = StructType([
    StructField("TableName", StringType(), False),
    StructField("DatabaseName", StringType(), False),
    StructField("NumVersions", IntegerType(), False),
    StructField("NumFiles", IntegerType(), False),
    StructField("TotalSizeBytes", LongType(), False),
    StructField("TotalSizeReadable", StringType(), False)
])

def analyze_delta_table(full_table_name: str, table_name: str, db_name: str):
    """
    Analyzes a single table registered in the Spark Catalog.
    Uses DESCRIBE DETAIL to verify if it's Delta and extract metadata.

    :param full_table_name: The fully qualified table name (e.g., 'mydatabase.mytable').
    :param table_name: The simplified table name.
    :param db_name: The database name.
    """
    print(f"--- Starting analysis for table: {full_table_name} ---")

    try:
        # 1. Get Table Details (to find file count, size, and verify Delta format)
        # We use DESCRIBE DETAIL first because it is faster and contains the format info.
        detail_df = spark.sql(f"DESCRIBE DETAIL {full_table_name}")
        detail_row = detail_df.collect()[0]
        
        table_format = detail_row.format.upper()
        
        if table_format != "DELTA":
            print(f"  Skipping non-Delta table: {full_table_name} (Format: {table_format})")
            return

        total_files = detail_row.numFiles
        total_size_bytes = detail_row.sizeInBytes
        
        # Calculate size in MB for readability
        total_size_mb = total_size_bytes / (1024 * 1024)
        
        # 2. Get Table History (to find the number of versions)
        # Since we verified the format is DELTA, this query should succeed.
        history_df = spark.sql(f"DESCRIBE HISTORY {full_table_name}")
        num_versions = history_df.count()

        # Append the results to the global list
        analysis_results.append((
            table_name, 
            db_name, 
            num_versions, 
            total_files, 
            total_size_bytes, 
            f"{total_size_mb:.2f} MB"
        ))
        
        print(f"  Result -> Versions: {num_versions}, Files: {total_files}, Size: {total_size_mb:.2f} MB")

    except Exception as e:
        # This catch block handles tables that might exist in the metastore but are unreadable or corrupt
        print(f"  ERROR: Could not analyze table '{full_table_name}'. It might be inaccessible or corrupt.")
        print(f"  Details: {e}")
        # Append error row
        analysis_results.append((table_name, db_name, -1, -1, -1, "ERROR"))


# --- MAIN EXECUTION LOGIC ---

print("Starting Delta Lakehouse Table Discovery...")

# 1. DISCOVER ALL TABLES IN THE CONNECTED CONTEXT
try:
    # spark.catalog.listTables() finds all tables in the current Spark session's catalog (typically the Lakehouse's database)
    all_tables = spark.catalog.listTables()
    tables_to_analyze = [(t.name, t.database) for t in all_tables if t.tableType == 'MANAGED']
except Exception as e:
    print(f"FATAL ERROR: Could not list tables from the catalog. Please ensure the notebook is attached to a Lakehouse.")
    print(f"Details: {e}")
    tables_to_analyze = []

print(f"Found {len(tables_to_analyze)} potential tables to analyze.")

if tables_to_analyze:
    start_time = time.time()
    
    for table_name, db_name in tables_to_analyze:
        # Use backticks for table names to handle spaces or special characters
        full_table_name = f"`{db_name}`.`{table_name}`" if db_name else f"`{table_name}`"
        analyze_delta_table(full_table_name, table_name, db_name or "default")

    end_time = time.time()
    print(f"\nTotal analysis time: {end_time - start_time:.2f} seconds.")


# 2. CREATE FINAL REPORT DATAFRAME
if analysis_results:
    # Create and display the final DataFrame
    final_df = spark.createDataFrame(analysis_results, schema=results_schema)

    print("\n=======================================================")
    print("FINAL DELTA LAKE ANALYSIS REPORT (Automatic Discovery)")
    print("=======================================================")
    
    # Sort by size to identify the largest tables first
    final_df.sort(col("TotalSizeBytes").desc()).show(truncate=False)

    print("Analysis complete.")
else:
    print("\nNo Delta tables were found or analyzed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.functions import col
import time

# Initialize Spark session (automatically available in a Fabric notebook)
spark = SparkSession.builder.appName("DeltaLakehouseAnalyzer").getOrCreate()

# Global list to store the analysis results
analysis_results = []
results_schema = StructType([
    StructField("TableName", StringType(), False),
    StructField("DatabaseName", StringType(), False),
    StructField("NumVersions", IntegerType(), False),
    StructField("ActiveFiles", IntegerType(), False), # Active files currently read by Delta
    StructField("PhysicalFiles", IntegerType(), False), # All Parquet files on disk (including stale)
    StructField("TotalSizeBytes", LongType(), False),
    StructField("TotalSizeReadable", StringType(), False)
])

def analyze_delta_table(full_table_name: str, table_name: str, db_name: str):
    """
    Analyzes a single table registered in the Spark Catalog, calculating:
    - Version Count (DESCRIBE HISTORY)
    - Active File Count (DESCRIBE DETAIL)
    - Physical File Count on Disk (Hadoop FileSystem traversal)
    - Total Size (DESCRIBE DETAIL)

    :param full_table_name: The fully qualified table name (e.g., 'mydatabase.mytable').
    :param table_name: The simplified table name.
    :param db_name: The database name.
    """
    print(f"--- Starting analysis for table: {full_table_name} ---")

    physical_files = -1
    
    try:
        # 1. Get Table Details (to find active file count, size, and verify Delta format)
        detail_df = spark.sql(f"DESCRIBE DETAIL {full_table_name}")
        detail_row = detail_df.collect()[0]
        
        table_format = detail_row.format.upper()
        
        if table_format != "DELTA":
            print(f"  Skipping non-Delta table: {full_table_name} (Format: {table_format})")
            return

        active_files = detail_row.numFiles
        total_size_bytes = detail_row.sizeInBytes
        total_size_mb = total_size_bytes / (1024 * 1024)
        
        # 2. Get the physical storage path (Location)
        # We need this to count ALL files on disk, including logically deleted ones.
        extended_df = spark.sql(f"DESCRIBE EXTENDED {full_table_name}")
        location_row = extended_df.filter(col("col_name") == "Location").collect()
        print(location_row)
        
        if not location_row:
            raise Exception("Could not determine physical storage location.")
            
        table_path = location_row[0].data_type # The 'abfss://...' or '/lakehouse/default/Tables/...' path
        
        
        # 3. Get Physical File Count (including logically deleted/stale files)
        # This uses the underlying Hadoop FileSystem to list the directory recursively.
        try:
            # Access the JVM for the Hadoop FileSystem utility
            fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
                spark._jvm.java.net.URI(table_path), spark._jsc.hadoopConfiguration()
            )
            # Recursively find all Parquet files, but exclude the _delta_log directory
            # The pattern looks for files ending in .parquet under any non-_delta_log folder.
            files = fs.globStatus(spark._jvm.org.apache.hadoop.fs.Path(table_path + "/!(_delta_log)/**/*.parquet"))
            physical_files = len(files)
        except Exception as fs_e:
            print(f"  WARNING: Failed to count physical files using Hadoop FS. Check permissions or path: {fs_e}")
            physical_files = -2 # Flag for failed physical count
                
        # 4. Get Table History (Number of versions)
        history_df = spark.sql(f"DESCRIBE HISTORY {full_table_name}")
        num_versions = history_df.count()

        # Append the results to the global list
        analysis_results.append((
            table_name, 
            db_name, 
            num_versions, 
            active_files, 
            physical_files, 
            total_size_bytes, 
            f"{total_size_mb:.2f} MB"
        ))
        
        print(f"  Result -> Versions: {num_versions}, Active Files: {active_files}, Physical Files: {physical_files}, Size: {total_size_mb:.2f} MB")

    except Exception as e:
        # This catch block handles tables that might exist in the metastore but are unreadable or corrupt
        print(f"  ERROR: Could not analyze table '{full_table_name}'. It might be inaccessible or corrupt.")
        print(f"  Details: {e}")
        # Append error row
        analysis_results.append((table_name, db_name, -1, -1, -1, -1, "ERROR"))


# --- MAIN EXECUTION LOGIC ---

print("Starting Delta Lakehouse Table Discovery...")

# 1. DISCOVER ALL TABLES IN THE CONNECTED CONTEXT
try:
    # spark.catalog.listTables() finds all tables in the current Spark session's catalog (typically the Lakehouse's database)
    # Using 'MANAGED' table type is common for Delta tables in a Lakehouse
    all_tables = spark.catalog.listTables()
    tables_to_analyze = [(t.name, t.database) for t in all_tables if t.tableType == 'MANAGED']
except Exception as e:
    print(f"FATAL ERROR: Could not list tables from the catalog. Please ensure the notebook is attached to a Lakehouse.")
    print(f"Details: {e}")
    tables_to_analyze = []

print(f"Found {len(tables_to_analyze)} potential tables to analyze.")

if tables_to_analyze:
    start_time = time.time()
    
    for table_name, db_name in tables_to_analyze:
        # Use backticks for table names to handle spaces or special characters
        full_table_name = f"`{db_name}`.`{table_name}`" if db_name else f"`{table_name}`"
        analyze_delta_table(full_table_name, table_name, db_name or "default")

    end_time = time.time()
    print(f"\nTotal analysis time: {end_time - start_time:.2f} seconds.")


# 2. CREATE FINAL REPORT DATAFRAME
if analysis_results:
    # Create and display the final DataFrame
    final_df = spark.createDataFrame(analysis_results, schema=results_schema)

    print("\n=======================================================")
    print("FINAL DELTA LAKE ANALYSIS REPORT (Automatic Discovery)")
    print("=======================================================")
    
    # Sort by size to identify the largest tables first
    final_df.sort(col("TotalSizeBytes").desc()).show(truncate=False)

    print("Analysis complete.")
else:
    print("\nNo Delta tables were found or analyzed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType
from pyspark.sql.functions import col
import time


spark = SparkSession.builder.appName("DeltaLakehouseAnalyzer").getOrCreate()


analysis_results = []
results_schema = StructType([
    StructField("TableName", StringType(), False),
    StructField("DatabaseName", StringType(), False),
    StructField("NumVersions", IntegerType(), False),
    StructField("ActiveFiles", IntegerType(), False),
    StructField("PhysicalFiles", IntegerType(), False), 
    StructField("TotalSizeBytes", LongType(), False),
    StructField("TotalSizeReadable", StringType(), False)
])

def count_parquet_files_recursive(path_str: str) -> int:
    """
    Counts all .parquet files recursively in a given path, excluding the _delta_log directory.
    This method uses fs.listFiles(..., True) for reliable deep traversal.
    """
    file_count = 0
    try:
        # Get the FileSystem instance
        fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI(path_str), spark._jsc.hadoopConfiguration()
        )
        
        path = spark._jvm.org.apache.hadoop.fs.Path(path_str)
        
        if not fs.exists(path):
            return 0

        # Use fs.listFiles with recursive=True for robust file traversal
        it = fs.listFiles(path, True)
        
        while it.hasNext():
            file_status = it.next()
            file_path = file_status.getPath().toString()
            
            # 1. Must be a file
            # 2. Must end with .parquet (case-insensitive)
            # 3. Must NOT be inside the _delta_log directory
            if (file_status.isFile() and 
                file_path.lower().endswith(".parquet") and 
                "_delta_log" not in file_path):
                file_count += 1
                
        return file_count
    except Exception as e:
        print(f"  CRITICAL FS ERROR during physical file count: {e}")
        return -2 # Flag for failed physical count

def analyze_delta_table(full_table_name: str, table_name: str, db_name: str):
    """
    Analyzes a single table registered in the Spark Catalog, calculating:
    - Version Count (DESCRIBE HISTORY)
    - Active File Count (DESCRIBE DETAIL)
    - Physical File Count on Disk (Recursive listStatus)
    - Total Size (DESCRIBE DETAIL)

    :param full_table_name: The fully qualified table name (e.g., 'mydatabase.mytable').
    :param table_name: The simplified table name.
    :param db_name: The database name.
    """
    #print(f"--- Starting analysis for table: {full_table_name} ---")

    physical_files = -1
    
    try:
        # 1. Get Table Details (to find active file count, size, and verify Delta format)
        detail_df = spark.sql(f"DESCRIBE DETAIL {full_table_name}")
        detail_row = detail_df.collect()[0]
        
        table_format = detail_row.format.upper()
        
        if table_format != "DELTA":
            print(f"  Skipping non-Delta table: {full_table_name} (Format: {table_format})")
            return

        active_files = detail_row.numFiles
        
        # FIX: Corrected variable name from detail_size_bytes to detail_row.sizeInBytes
        total_size_bytes = detail_row.sizeInBytes
        total_size_mb = total_size_bytes / (1024 * 1024)
        
        # 2. Get the physical storage path (Location)
        extended_df = spark.sql(f"DESCRIBE EXTENDED {full_table_name}")
        location_row = extended_df.filter(col("col_name") == "Location").collect()
        
        if not location_row:
            raise Exception("Could not determine physical storage location.")
            
        # Confirmed fix from previous step: using data_type for the path
        table_path = location_row[0].data_type
        
        # 3. Get Physical File Count using robust recursive listing
        physical_files = count_parquet_files_recursive(table_path)
                
        # 4. Get Table History (Number of versions)
        history_df = spark.sql(f"DESCRIBE HISTORY {full_table_name}")
        num_versions = history_df.count()

        # Append the results to the global list
        analysis_results.append((
            table_name, 
            db_name, 
            num_versions, 
            active_files, 
            physical_files, 
            total_size_bytes, 
            f"{total_size_mb:.2f} MB"
        ))
        
       # print(f"  Result -> Versions: {num_versions}, Active Files: {active_files}, Physical Files: {physical_files}, Size: {total_size_mb:.2f} MB")

    except Exception as e:
        # This catch block handles tables that might exist in the metastore but are unreadable or corrupt
        print(f"  ERROR: Could not analyze table '{full_table_name}'. It might be inaccessible or corrupt.")
        print(f"  Details: {e}")
        # Append error row
        analysis_results.append((table_name, db_name, -1, -1, -1, -1, "ERROR"))


# --- MAIN EXECUTION LOGIC ---

print("Starting Delta Lakehouse Table Discovery...")


try:
    # spark.catalog.listTables() finds all tables in the current Spark session's catalog (typically the Lakehouse's database)
    # Using 'MANAGED' table type is common for Delta tables in a Lakehouse
    all_tables = spark.catalog.listTables()
    tables_to_analyze = [(t.name, t.database) for t in all_tables if t.tableType == 'MANAGED']
except Exception as e:
    print(f"FATAL ERROR: Could not list tables from the catalog. Please ensure the notebook is attached to a Lakehouse.")
    print(f"Details: {e}")
    tables_to_analyze = []

print(f"Found {len(tables_to_analyze)} potential tables to analyze.")

if tables_to_analyze:
    start_time = time.time()
    
    for table_name, db_name in tables_to_analyze:
        # Use backticks for table names to handle spaces or special characters
        full_table_name = f"`{db_name}`.`{table_name}`" if db_name else f"`{table_name}`"
        analyze_delta_table(full_table_name, table_name, db_name or "default")

    end_time = time.time()
    print(f"\nTotal analysis time: {end_time - start_time:.2f} seconds.")



if analysis_results:
    # Create and display the final DataFrame
    final_df = spark.createDataFrame(analysis_results, schema=results_schema)

    print("\n=======================================================")
    print("FINAL DELTA LAKE ANALYSIS REPORT (Automatic Discovery)")
    print("=======================================================")
    
    # Sort by size to identify the largest tables first
    # final_df.sort(col("TotalSizeBytes").desc()).show(truncate=False)
    display(final_df)

    print("Analysis complete.")
else:
    print("\nNo Delta tables were found or analyzed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
