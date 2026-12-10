# Jupyter + PySpark 3.5.3 for the ML notebook (step 8).
# Same Spark version as the cluster, so the saved model can be loaded later by the streaming job.
FROM python:3.11-slim-bookworm

# Spark runs on Java: install a Java runtime (and "ps", used by Spark's scripts).
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

WORKDIR /work
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

EXPOSE 8888
# Start JupyterLab with no password (it is only reachable from your own PC).
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", \
     "--ServerApp.token=", "--ServerApp.password=", "--ServerApp.root_dir=/work"]
