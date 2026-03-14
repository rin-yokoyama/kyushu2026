from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
import argparse
from pathlib import Path
import re
from waveform_fitter import fit_waveforms

def process_mira_data(dataFrame: DataFrame) -> DataFrame:
    # Extract id (channel) and geo
    df = df.withColumn("id", F.expr("trace[0]"))
    df = df.withColumn("geo", F.expr("trace[2]"))
    # Get ts
    df_ts = df_mira.filter("id==10")
    df_ts = df_ts.withColumn("ets_hi", F.expr("trace[6]"))
    df_ts = df_ts.withColumn("ets_lo", F.expr("trace[7]"))
    df_ts = df_ts.withColumn("ets_lo_u", F.expr("CASE WHEN ets_lo < 0 THEN 65536 + ets_lo ELSE ets_lo END"))
    df_ts = df_ts.withColumn("ets", F.expr("ets_lo_u + ets_hi*65536"))
    df_ts = df_ts.select("event_id","ets")
    df = df.join(df_ts, on=["event_id"], how="left").filter("id<10")
    # Slice waveform part of the data
    df = df.withColumn("waveform", "slice(trace, 9, 500)").select("event_id","ets","geo","id","waveform")

    # Subtract baseline
    BASELINE_LENGTH=100 # Number of samples to use for baseline calculation
    result_df = df_mira.withColumn(
        "baseline",
        F.aggregate(
            F.slice(F.col("waveform"), 1, BASELINE_LENGTH),
            F.lit(0),
            lambda acc, x: acc + x
        )/F.lit(BASELINE_LENGTH)
    )
    df = df.withColumn("waveform_b", F.expr("transform(waveform, x -> x - baseline)")).drop("baseline").drop("waveform")

    # Calculate Max
    df = df.withColumn("waveform_max", F.expr("array_max(waveform_b)"))
    # Calculate QDC
    QDC_START=100
    QDC_WIDTH=200
    df.createOrReplaceTempView("df")
    rdf = spark.sql(
    f"""
        SELECT
            *,
            AGGREGATE(
                SLICE(waveform_b, {QDC_START}, {QDC_WIDTH}),
                0.0D,
                (acc, x) -> acc + x
            ) AS qdc
        FROM
            df
    """)
    return rdf

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='process Csi data from mira')

    parser.add_argument('input_file_105', help='input file 105')
    parser.add_argument('input_file_107', help='input file 107')
    parser.add_argument('--output-file', help='output file (default: [inputfile]_csi.parquet)')
    parser.add_argument('--fit-waveform', action='store_true', help='Flag to enable waveform fitting')
    parser.add_argument('--output-waveform', action='store_true', help='Flag to output waveform data')
    args = parser.parse_args()

    # input filenames
    fname_105 = args.input_file_105
    fname_107 = args.input_file_107

    # stem = filename - extension
    stem = Path(fname).stem
    # Extract runname from stem (runxxxx where xxxx is digits)
    match = re.search(r'run\d{4}', stem)
    if match:
        runname = match.group()
    else:
        runname = stem  # fallback to full stem if no match
    print('stem_csi=',stem)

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

    # Open parquet Files
    df_105 = spark.read.parquet(fname_105)
    df_107 = spark.read.parquet(fname_107)

    df_105 = process_mira_data(df_105)
    df_107 = process_mira_data(df_107)
    rdf = df_105.union(df_107)
    
    if args.fit_waveform:
        rdf = rdf.withColumn("fit_params", fit_waveforms(F.col("waveform_b")))

    if not args.output_waveform:
        rdf = rdf.drop("waveform_b")
        
    # Write to parquet
    if args.output_file:
        ofname = args.output_file
    else:
        ofname = stem + ("_csi.parquet")
        
    runname = stem.split("_")[0]
    rdf = rdf.withColumn("runname",F.lit(runname))
    rdf.printSchema()
    rdf.write.mode("overwrite").parquet(ofname)
    print(f"Written processed CsI data to {ofname}")