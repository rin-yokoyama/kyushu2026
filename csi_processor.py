from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
import argparse
from pathlib import Path
import re
from waveform_fitter import fit_waveforms

THRESHOLD = 0 # Threshold on waveform_max
BASELINE_LENGTH=50 # Number of samples to use for baseline calculation

# Trapezoidal filter parameters
RISE=30
FLATTOP=100

def process_mira_data(df: DataFrame, traceFilter: bool = False) -> DataFrame:
    df_ts = df.filter("id==10")
    if traceFilter:
        df = df.filter("trace[400] - trace[9] > 200") \
               .filter("trace[410] - trace[19] > 200") \
               .filter("trace[420] - trace[29] > 200") 
#        df = df.withColumn("trace_f", F.expr("slice(trace, 9, 59)")) \
#               .withColumn("trace_r", F.expr("slice(trace, 400, 450)")) \
#               .withColumn("avg_f", F.expr("aggregate(trace_f, 0D, (acc, x) -> acc + x)")) \
#               .withColumn("avg_r", F.expr("aggregate(trace_r, 0D, (acc, x) -> acc + x)")) \
#               .filter("(avg_f-avg_r)/50 > 200").drop("trace_f").drop("trace_r").drop("avg_f").drop("avg_r").persist()
                           
    # Extract id (channel) and geo
    df = df.withColumn("id", F.expr("trace[0]"))
    df = df.withColumn("geo", F.expr("trace[2]"))
    # Get ts
    df_ts = df.filter("id==10")
    df_ts = df_ts.withColumn("ets_hi", F.expr("trace[6]"))
    df_ts = df_ts.withColumn("ets_lo", F.expr("trace[7]"))
    df_ts = df_ts.withColumn("ets_lo_u", F.expr("CASE WHEN ets_lo < 0 THEN 65536 + ets_lo ELSE ets_lo END"))
    df_ts = df_ts.withColumn("ets", F.expr("ets_lo_u + ets_hi*65536"))
    df_ts = df_ts.select("event_id","ets")
    df = df.join(df_ts, on=["event_id"], how="left").filter("id<10")
    # Slice waveform part of the data
    df = df.withColumn("waveform", F.expr("slice(trace, 9, 500)")).select("event_id","ets","geo","id","waveform")

    # Subtract baseline

    df = df.withColumn(
        "baseline",
        F.aggregate(
            F.slice(F.col("waveform"), 1, BASELINE_LENGTH),
            F.lit(0),
            lambda acc, x: acc + x
        )/F.lit(BASELINE_LENGTH)
    )#.withColumn("baseline", F.col("baseline").cast("float"))
    df = df.withColumn("waveform_b", F.expr("transform(waveform, x -> x - baseline)")).drop("baseline").drop("waveform")

    # Calculate Max
    df = df.withColumn("waveform_max", F.expr("array_max(waveform_b)"))
    return df
    # Calculate QDC
#    QDC_START=100
#    QDC_WIDTH=200
#    df.createOrReplaceTempView("df")
#    rdf = spark.sql(
#    f"""
#        SELECT
#            *,
#            AGGREGATE(
#                SLICE(waveform_b, {QDC_START}, {QDC_WIDTH}),
#                0.0D,
#                (acc, x) -> acc + x
#            ) AS qdc
#        FROM
#            df
#    """)
#    return rdf

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='process Csi data from mira')

    parser.add_argument('input_file_1', help='input file 105')
    parser.add_argument('--input-file2', help='input file 107')
    parser.add_argument('--output-file', help='output file (default: [inputfile]_csi.parquet)')
    parser.add_argument('--fit-waveform', action='store_true', help='Flag to enable waveform fitting')
    parser.add_argument('--output-waveform', action='store_true', help='Flag to output waveform data')
    parser.add_argument('--decode-only', action='store_true', help='Flag to output just decoded data')
    parser.add_argument('--trace-filter', action='store_true', help='Flag to enable trace rejection')
    parser.add_argument('--gpu', action='store_true', help='flag to use gpu')
    args = parser.parse_args()

    # input filename
    fname_1 = args.input_file_1

    # stem = filename - extension
    stem = Path(fname_1).stem
    # Extract runname from stem (runxxxx where xxxx is digits)
    match = re.search(r'run\d{4}', stem)
    if match:
        runname = match.group()
    else:
        runname = stem  # fallback to full stem if no match
    print('stem_csi=',stem)

    # Create a spark session with GPU
    # spark.sql.shuffle.partitions = number of cores is optimal
    if args.gpu:
        spark = SparkSession.builder.master("local[30]") \
            .config("spark.driver.memory","40g") \
            .config("spark.executor.memory","40g") \
            .config("spark.sql.shuffle.partitions","25") \
            .config("spark.jars","/home/kyushu2026/opt/spark-oedo/scala_package/target/scala-2.13/spark-oedo-package_2.13-1.0.jar,/home/kyushu2026/opt/rapids/rapids-4-spark_2.13-25.10.0.jar") \
            .config("spark.rapids.sql.concurrentGpuTasks","2") \
            .config("spark.rapids.memory.pinnedPool.size","2g") \
            .config("spark.sql.files.maxPartitionBytes","512m") \
            .config("spark.kryo.registrator","com.nvidia.spark.rapids.GpuKryoRegistrator") \
            .config("spark.plugins","com.nvidia.spark.SQLPlugin") \
            .config("spark.rapids.memory.gpu.allocFraction","0.8") \
            .config("spark.rapids.memory.gpu.minAllocFraction","0.01") \
            .config("spark.rapids.sql.rowBasedUDF.enabled","true") \
            .config("spark.rapids.sql.udfCompiler.enabled","true") \
            .getOrCreate()
            #.config("spark.rapids.sql.explain","NONE") \
            #.config("spark.eventLog.enabled","true") \
            #.config("spark.eventLog.dir","/home/kyushu2026/notebooks/eventLogs/") \
        spark.sparkContext.setLogLevel("ERROR")
    else:
        spark = SparkSession.builder.master("local[30]").getOrCreate()

    # Open parquet Files
    print(f"Scanning {fname_1}")
    df_1 = spark.read.parquet(fname_1)
    rdf = process_mira_data(df_1, args.trace_filter)
    
    if args.input_file2:
        fname_2 = args.input_file2
        print(f"Scanning {fname_2}")
        df_2 = spark.read.parquet(fname_2)
        df_2 = process_mira_data(df_2, args.trace_filter)
        rdf = rdf.union(df_2)
        
    rdf = rdf.filter(f"waveform_max > {THRESHOLD}")

    if not args.decode_only:
        spark._jvm.waveform.TrapezoidalFilter.registerUDF(spark._jsparkSession)
        rdf = rdf.withColumn("filtered", F.expr(f"trapezoidal_filter(waveform_b, {RISE}, {FLATTOP})")) \
             .withColumn("filtered_max", F.expr("array_max(filtered)")) 
             #.withColumn("ft", F.expr("slice(filtered, 180, 250)")) \
             #.withColumn("ft_q", F.expr("aggregate(ft, 0D, (acc, x) -> acc + x)")).drop("ft")
    
    if args.fit_waveform:
        rdf = rdf.withColumn("fit_params", fit_waveforms(F.col("waveform_b")))

    if not args.output_waveform:
        rdf = rdf.drop("waveform_b")
        if not args.decode_only:
            rdf = rdf.drop("filtered")
        
    # Write to parquet
    if args.output_file:
        ofname = args.output_file
    else:
        ofname = stem + ("_csi.parquet")
        
    runname = stem.split("_")[0]
    rdf = rdf.withColumn("runname",F.lit(runname))
    rdf.explain()
    rdf.printSchema()
    rdf.write.mode("overwrite").parquet(ofname)
    print(f"Written processed CsI data to {ofname}")