"""Reference data silver validates against."""
from cdr.generate import SITES


def known_sites(spark):
    return spark.createDataFrame([(s,) for s in SITES], "site_id string")
