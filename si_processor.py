from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
import argparse
from pathlib import Path
import re


def decode_scaler_data(dataFrame: DataFrame, spark: SparkSession) -> DataFrame:
    # Register decoder UDF
    spark._jvm.decoders.SIS3820Decoder.registerUDF(spark._jsparkSession)
    # Decode raw segment block
    df = dataFrame.filter("mod==36").select("event_number", F.expr("decode_sis3820_segdata(data)").alias("segdata"))
    # Output columns
    df = df.withColumn("scr0",F.expr("segdata[0].measurement"))
    df = df.withColumn("scr1",F.expr("segdata[1].measurement"))
    df = df.withColumn("ts",F.expr("segdata[31].measurement")).drop("segdata")
    return df

def decode_v1290_data(dataFrame: DataFrame, spark: SparkSession) -> DataFrame:    
    CH2NS=0.0244140625
    # Register decoder UDF
    spark._jvm.decoders.V1290Decoder.registerUDF(spark._jsparkSession)
    # Decode raw segment block
    df = dataFrame.filter("mod==25").select("event_number", F.explode("decode_v1290_segdata(data)").alias("segdata"))
    df = df.select("*","segdata.*").drop("segdata")
    # Extract Tref channel
    df_tref = df.filter("channel==31 AND edge==0").select("event_number","measurement").withColumnRenamed("measurement","tref")
    # Append Tref timing to all data
    df = df.join(df_tref, on=["event_number"], how="inner")
    # Subtract Tref timing and convert it to ns scale
    df = df.withColumn("tcal", F.expr(f"(measurement - tref) * {CH2NS}"))

    return df.select("event_number","channel","tcal")


def decode_madc_data(dataFrame: DataFrame, spark: SparkSession) -> DataFrame:
    # Register decoder UDF
    spark._jvm.decoders.MXDCDecoder.registerUDF(spark._jsparkSession)
    # Decode raw segment block
    df = dataFrame.filter("mod==32").select("event_number", F.explode("decode_mxdc_segdata(data)").alias("segdata"))
    df = df.select("*", "segdata.*").drop("segdata").withColumnRenamed("measurement","adc")

    return df.select("event_number","geo","channel","adc")
    

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='process si data from mpv')

    parser.add_argument('input_file', help='input file')
    parser.add_argument('--output-file', help='output file (default: [inputfile]_si.parquet)')
    args = parser.parse_args()

    # input filename
    fname = args.input_file

    # stem = filename - extension
    stem = Path(fname).stem
    # Extract runname from stem (runxxxx where xxxx is digits)
    match = re.search(r'run\d{4}', stem)
    if match:
        runname = match.group()
    else:
        runname = stem  # fallback to full stem if no match
    print('stem_si=',stem)

    # Create a spark session with GPU
    # spark.sql.shuffle.partitions = number of cores is optimal
    spark = SparkSession.builder.master("local[20]") \
            .config("spark.driver.memory","10g") \
            .config("spark.executor.memory","10g") \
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

    # Open parquet File
    df = spark.read.parquet(fname)

    # Call module decoders
    rdf = df.select("event_number")
    rdf = rdf.join(decode_scalar_data(df, spark), on=["event_number"], how="left")
    rdf = rdf.join(decode_v1290_data(df, spark), on=["event_number"], how="left")
    rdf = rdf.join(decode_mxdc_data(df, spark), on=["event_number"], how="left")

    # Write to parquet
    if args.output_file:
        ofname = args.output_file
    else:
        ofname = stem + ("_si.parquet")

    rdf = rdf.withColumn("runname",F.lit(stem))
    rdf.printSchema()
    rdf.write.mode("overwrite").parquet(ofname)
    print(f"Written processed Si data to {ofname}")