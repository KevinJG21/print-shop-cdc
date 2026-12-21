FROM apache/airflow:3.4.1-python3.12

# Pin airflow itself so pip can't upgrade or downgrade it while adding our two libraries.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "pymssql>=2.3" "Faker>=30"
