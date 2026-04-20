FROM apache/airflow:2.7.1

# Installation des dépendances Python requises pour nos DAGs
RUN pip install --no-cache-dir pymongo pandas
