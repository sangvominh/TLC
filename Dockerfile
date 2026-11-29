# Mở rộng từ image Apache Spark chính thức, bổ sung numpy để chạy PySpark MLlib (K-Means, StandardScaler)
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir numpy || (apt-get update && apt-get install -y --no-install-recommends python3-numpy && rm -rf /var/lib/apt/lists/*)
