FROM iomete.azurecr.io/iomete/spark-py:3.5.5-v6

ARG spark_uid=1001

WORKDIR "/app"

USER 0

COPY infra/requirements.txt ./
RUN pip install -r requirements.txt --break-system-packages

COPY config.py history.py inventory.py job.py models.py persistence.py redaction.py reporting.py rules.py spark_persistence.py driver.py ./

# IOMETE runs Spark pods as 1001:1001; entrypoint.sh (java_opts.txt) and the
# CSV/Markdown reports write into the working directory.
RUN chown -R ${spark_uid}:${spark_uid} /app

USER ${spark_uid}
