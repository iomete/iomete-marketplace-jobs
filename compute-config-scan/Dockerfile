FROM iometerelease.azurecr.io/iomete/spark-py:3.5.9-v2

WORKDIR /app

# The job is this one file. It needs the Python standard library and the PySpark of the image, nothing
# else, so nothing is installed and the image stays the Spark image plus one file.
COPY spark_config_scan.py ./
