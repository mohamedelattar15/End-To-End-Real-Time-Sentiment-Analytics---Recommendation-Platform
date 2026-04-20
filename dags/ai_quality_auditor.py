from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from pymongo import MongoClient
import pandas as pd
import os

# Configuration
MONGO_URI = "mongodb://mongodb:27017/"
REPORTS_DIR = "/opt/airflow/reports"

default_args = {
    'owner': 'antigravity',
    'start_date': datetime(2026, 4, 1),
    'retries': 1,
}

def audit_model_quality():
    """Vérifie la cohérence entre Score (humain) et Sentiment (IA)."""
    client = MongoClient(MONGO_URI)
    db = client["amazon"]
    collection = db["reviews"]
    
    df = pd.DataFrame(list(collection.find().limit(1000)))
    if df.empty:
        return

    # Logique d'audit : 
    # Un score de 1 ou 2 devrait être 'Négatif'
    # Un score de 4 ou 5 devrait être 'Positif'
    
    mismatches = df[
        ((df['Score'] <= 2) & (df['Sentiment'] == 'Positif')) |
        ((df['Score'] >= 4) & (df['Sentiment'] == 'Négatif'))
    ]
    
    error_rate = (len(mismatches) / len(df)) * 100
    
    report = f"""
    === AUDIT QUALITÉ IA ({datetime.now().strftime('%Y-%m-%d')}) ===
    Taux d'erreur détecté : {error_rate:.2f}%
    Nombre de contradictions majeures : {len(mismatches)}
    Statut : {"🚨 RÉENTRAÎNEMENT REQUIS" if error_rate > 10 else "✅ MODÈLE STABLE"}
    """
    
    # Sauvegarde du rapport d'audit
    filepath = os.path.join(REPORTS_DIR, "ai_audit_log.txt")
    with open(filepath, "a", encoding="utf-8") as f:
        f.write(report + "\n")
    
    print(report)

with DAG(
    'ai_quality_auditor',
    default_args=default_args,
    description='Audit hebdomadaire de la précision de l\'IA',
    schedule_interval='@weekly',
    catchup=False
) as dag:

    audit_task = PythonOperator(
        task_id='audit_model_quality',
        python_callable=audit_model_quality,
    )
