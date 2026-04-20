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
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def generate_daily_report():
    """Extraction et génération du rapport HTML."""
    client = MongoClient(MONGO_URI)
    db = client["amazon"]
    collection = db["reviews"]
    
    # 1. Extraction des dernières 24h
    yesterday = datetime.now() - timedelta(days=1)
    # Note: Dans ce projet, on prend tout pour la démo si peu de data
    cursor = collection.find({})
    df = pd.DataFrame(list(cursor))
    
    if df.empty:
        print("⚠️ Aucune donnée trouvée dans MongoDB.")
        return

    # 2. Statistiques
    total_reviews = len(df)
    sentiment_counts = df['Sentiment'].value_counts().to_dict()
    avg_score = round(df['Score'].mean(), 2)
    
    # 3. Génération HTML
    html_content = f"""
    <html>
    <head>
        <style>
            body {{ font-family: 'Inter', sans-serif; background: #0f172a; color: white; padding: 40px; }}
            .card {{ background: rgba(255,255,255,0.05); border-radius: 15px; padding: 20px; border: 1px solid rgba(255,255,255,0.1); }}
            h1 {{ color: #7c3aed; }}
            .metric {{ font-size: 2em; font-weight: bold; color: #10b981; }}
        </style>
    </head>
    <body>
        <h1>📊 Rapport Quotidien des Sentiments Amazon</h1>
        <p>Généré le : {datetime.now().strftime('%Y-%m-%d %H:%M')}</p>
        
        <div class="card">
            <h3>Vue d'ensemble</h3>
            <p>Total avis traités : <span class="metric">{total_reviews}</span></p>
            <p>Score Moyen : <span class="metric">{avg_score}/5</span></p>
        </div>
        
        <div class="card" style="margin-top: 20px;">
            <h3>Répartition</h3>
            <ul>
                <li>Positifs : {sentiment_counts.get('Positif', 0)}</li>
                <li>Neutres : {sentiment_counts.get('Neutre', 0)}</li>
                <li>Négatifs : {sentiment_counts.get('Négatif', 0)}</li>
            </ul>
        </div>
    </body>
    </html>
    """
    
    # 4. Sauvegarde
    filename = f"report_{datetime.now().strftime('%Y%m%d_%H%M')}.html"
    filepath = os.path.join(REPORTS_DIR, filename)
    
    with open(filepath, "w", encoding="utf-8") as f:
        f.write(html_content)
    
    print(f"✅ Rapport généré avec succès : {filepath}")

with DAG(
    'daily_sentiment_digest',
    default_args=default_args,
    description='Génère un rapport quotidien sur les sentiments Amazon',
    schedule_interval='@daily',
    catchup=False
) as dag:

    report_task = PythonOperator(
        task_id='generate_daily_report',
        python_callable=generate_daily_report,
    )
