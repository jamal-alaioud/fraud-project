# Our own Spark image = official Spark 3.5.3 + two Python libraries:
#   psycopg2 -> lets Spark write to PostgreSQL with "upsert"
#   numpy    -> needed later by Spark MLlib (step 9)
FROM apache/spark:3.5.3

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-psycopg2 python3-numpy \
 && rm -rf /var/lib/apt/lists/*
