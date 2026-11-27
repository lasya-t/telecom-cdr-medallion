from pyspark.sql import SparkSession


def session() -> SparkSession:
    s = (SparkSession.builder.master("local[2]").appName("cdr-medallion").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # overwrite only the days being written
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s
