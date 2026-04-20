from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from pymongo import MongoClient
import os

# Configuration
MONGO_URI = "mongodb://mongodb:27017/"
REPORTS_DIR = "/opt/airflow/reports"
THRESHOLD = 5 # Nombre d'avis négatifs en 15 min pour déclencher l'alerte

default_args = {
    'owner': 'antigravity',
    'start_date': datetime(2026, 4, 1),
}

def check_for_bad_buzz():
    """Détecte une vague d'avis négatifs récente."""
    client = MongoClient(MONGO_URI)
    db = client["amazon"]
    collection = db["reviews"]
    
    # 1. Filtre sur les 15 dernières minutes
    window_start = datetime.now() - timedelta(minutes=15)
    
    # Note: On compte les avis "Négatifs" récents
    # Dans une vraie prod, on filtrerait par TIMESTAMP. 
    # Ici, pour la démo, on regarde les 20 derniers avis.
    recent_reviews = list(collection.find().sort("_id", -1).limit(20))
    negatives = [r for r in recent_reviews if r.get('Sentiment') == 'Négatif']
    
    count_neg = len(negatives)
    
    if count_neg >= THRESHOLD:
        alert_msg = f"🚨 [BAD BUZZ DETECTED] {count_neg} avis négatifs sur les 20 derniers !"
        print(alert_msg)
        
        # Création d'un fichier d'alerte visible sur l'hôte
        with open(os.path.join(REPORTS_DIR, "CRITICAL_ALERT.txt"), "w") as f:
            f.write(f"DATE: {datetime.now()}\nALERTE: {alert_msg}")
    else:
        print(f"✅ RAS : Uniquement {count_neg} avis négatifs.")

with DAG(
    'bad_buzz_alert',
    default_args=default_args,
    description='Alerte en cas de vague massive d\'avis négatifs',
    schedule_interval='*/15 * * * *',
    catchup=False
) as dag:

    alert_task = PythonOperator(
        task_id='check_for_bad_buzz',
        python_callable=check_for_bad_buzz,
    )
