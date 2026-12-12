import sys
print("Python:", sys.executable)

import numpy
print("NumPy:", numpy.__version__)

import scipy
print("SciPy:", scipy.__version__)

import pyspark
print("PySpark:", pyspark.__file__)

from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[2]").appName("ImportTest").getOrCreate()
print("SparkSession: OK")
spark.stop()
