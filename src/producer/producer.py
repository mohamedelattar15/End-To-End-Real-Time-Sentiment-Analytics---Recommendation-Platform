import pandas as pd
import json
import time
import random
from kafka import KafkaProducer

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

def start_producer():
    # 1. Configuration du producteur
    # On se connecte à localhost:9092 car le script tourne sur votre machine hôte
    try:
        producer = KafkaProducer(
            bootstrap_servers=['localhost:9093'],
            value_serializer=json_serializer
        )
        print("✅ Connecté au broker Kafka sur 127.0.0.1:9093")
    except Exception as e:
        print(f"❌ Erreur de connexion Kafka : {e}")
        return

    # 2. Chargement du dataset
    data_path = "data/Reviews.csv"
    print(f"📥 Lecture de {data_path}...")
    try:
        # On commence par charger 10 000 lignes pour un démarrage rapide
        df = pd.read_csv(data_path, nrows=10000)
        # On ne garde que les colonnes utiles pour le stream
        reviews = df[['Id', 'ProductId', 'Text', 'Score']].dropna().to_dict('records')
        print(f"Loaded {len(reviews)} reviews.")
    except Exception as e:
        print(f"❌ Erreur lors de la lecture du CSV : {e}")
        return

    # 3. Boucle d'envoi (Simulation temps réel)
    print("🚀 Début de l'envoi des messages (Ctrl+C pour arrêter)...")
    
    count = 0
    for review in reviews:
        try:
            # Envoi vers le topic 'amazon-reviews'
            producer.send('amazon-reviews', review)
            
            count += 1
            print(f"[{count}] Message envoyé ID:{review['Id']} - Score:{review['Score']}")
            
            # Pause de 1 seconde (Option A)
            time.sleep(1)
            
        except Exception as e:
            print(f"⚠️ Erreur lors de l'envoi : {e}")
            break

    producer.flush()
    print("✨ Fin du stream.")

if __name__ == "__main__":
    start_producer()
