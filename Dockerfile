FROM apache/airflow:3.4.0-python3.12

# Extra Python packages for the pipeline, pinned in requirements.txt.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
