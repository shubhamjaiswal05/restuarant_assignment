#!/bin/bash

# Path to your Spark home
SPARK_HOME=/path/to/spark

# Path to your application JAR or Python file
APP_JAR=/path/to/your-application.jar
# Or for Python: APP_PY=/path/to/your_script.py

# Main class if using Scala/Java JAR
MAIN_CLASS= com.assignment.DataPipelineMain

# Application arguments (optional)
APP_ARGS="arg1 arg2"

# Master URL, e.g., local[*], yarn, mesos, spark://host:port
MASTER=local[*]

# Deploy mode: client or cluster (for cluster manager like YARN)
DEPLOY_MODE=cluster

# Additional Spark configurations (optional)
SPARK_CONF="--conf spark.executor.memory=4g --conf spark.driver.memory=2g"

# Run spark-submit
$SPARK_HOME/bin/spark-submit \
  --class $MAIN_CLASS \
  --master $MASTER \
  --deploy-mode $DEPLOY_MODE \
  --conf spark.executor.instances=4 \
  --conf spark.executor.cores=4 \
  --conf  spark.executor.memory=6g \
  -conf spark.sql.shuffle.partitions=50 \
  --conf spark.sql.dynamicAllocation.enabled=true \
  --conf spark.sql.dynamicAllocation.minExecutors=4 \
  ---conf spark.sql.dynamicAllocation.maxExecutors=50 \
  --conf spark.sql.dynamicAllocation.initialExecutors=4 \
  -conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  $APP_JAR $APP_ARGS
