from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
import argparse
from pathlib import Path
import re
from sparkOEDOModules.procModules.timestampJoin import timestampJoin

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Merge Csi and Si data')

    parser.add_argument('input_file_si', help='input file for si data')
    parser.add_argument('input_file_csi', help='input file for csi data')
    parser.add_argument('--output-file', help='output file (default: [runname_merged.parquet)')
    args = parser.parse_args()

    # filenames
    fname_si = args.input_file_si
    fname_csi = args.input_file_csi
    
    # stem = filename - extension
    stem = Path(fname_si).stem
    # Extract runname from stem (runxxxx where xxxx is digits)
    match = re.search(r'run\d{4}', stem)
    if match:
        runname = match.group()
    else:
        runname = stem  # fallback to full stem if no match
    print('stem_csi=',stem)
    
    # Create a spark session with GPU
    # spark.sql.shuffle.partitions = number of cores is optimal
    spark = SparkSession.builder.master("local[30]") \
            .config("spark.driver.memory","30g") \
            .config("spark.executor.memory","30g") \
            .config("spark.sql.shuffle.partitions","20") \
            .config("spark.jars","/home/kyushu2026/opt/spark-oedo/scala_package/target/scala-2.13/spark-oedo-package_2.13-1.0.jar,/home/kyushu2026/opt/rapids/rapids-4-spark_2.13-25.10.0.jar") \
            .config("spark.rapids.sql.explain","NONE") \
            .config("spark.rapids.sql.concurrentGpuTasks","2") \
            .config("spark.rapids.memory.pinnedPool.size","2g") \
            .config("spark.sql.files.maxPartitionBytes","512m") \
            .config("spark.kryo.registrator","com.nvidia.spark.rapids.GpuKryoRegistrator") \
            .config("spark.plugins","com.nvidia.spark.SQLPlugin") \
            .config("spark.rapids.memory.gpu.allocFraction","0.8") \
            .config("spark.rapids.memory.gpu.minAllocFraction","0.01") \
            .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    # Open parquet Files
    df_si = spark.read.parquet(fname_si)
    df_csi = spark.read.parquet(fname_csi)

    rdf = timestampJoin(df_si, df_csi, "ts", "ets", "left", time_tolerance = 10)
    
    # Write to parquet
    if args.output_file:
        ofname = args.output_file
    else:
        ofname = stem + ("_merged.parquet")
        
    rdf.printSchema()
    rdf.write.mode("overwrite").parquet(ofname)
    print(f"Written merged data to {ofname}")