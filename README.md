# 📡 Amazon Sentiment Tracker : Live Analytics & Intelligence Platform

[![Project Version](https://img.shields.io/badge/Version-1.0.0-blue?style=for-the-badge)](#)
[![Stack](https://img.shields.io/badge/Stack-Spark_|_Kafka_|_Mongo_|_Airflow-orange?style=for-the-badge)](#)

Ce projet est une plateforme de **Data Engineering & IA en temps réel** ultra-complète. Elle traite les flux d'avis Amazon pour prédire les sentiments, calculer des taux de satisfaction produits et orchestrer des alertes intelligentes.

---

## 🏗️ Architecture Technique (Kappa)

Le pipeline est conçu pour une scalabilité horizontale et une tolérance aux pannes maximale.

```mermaid
graph TD
    subgraph "Ingestion (Kafka Layer)"
        A[Amazon CSV Dataset] --> B[Python Producer]
        B --> C[Apache Kafka - Topic: amazon-reviews]
    end

    subgraph "Processing (Spark Intelligence)"
        C --> D[Spark Structured Streaming]
        D --> E[NLP Cleaning - Regex/Lower]
        E --> F[MLlib Prediction Model]
        F --> G[(MongoDB - Sync Layer)]
    end

    subgraph "Automation & Observability (Airflow)"
        H[Airflow Orchestrator] --> I[DAG: Bad Buzz Detector]
        H --> J[DAG: AI Quality Auditor]
        H --> K[DAG: Daily Sentiment Digest]
        G -- Data Feed --> H
    end

    subgraph "Visualization & Business Logic"
        G --> L[Flask Backend]
        L --> M[UI: Live Monitor Tab]
        L --> N[UI: Smart Insights Tab]
    end
```

---

## 🚀 Fonctionnalités Majeures

*   **⚡ Analyse au Vol** : Prédiction de sentiment (Positif / Neutre / Négatif) en quelques millisecondes sur le flux montant.
*   **💡 Système de Recommandation** : Identification automatique des produits "Top 10" basés sur le taux de satisfaction réel des clients.
*   **📊 UI Premium** : Dashboard moderne à deux onglets (Monitor en direct & Insights Smart).
*   **🐘 Orchestration Avancée** : 4 DAGs Airflow pour l'audit de qualité de l'IA et les alertes "Bad Buzz".

---

## 🧠 Spécifications de l'IA & Machine Learning

### Pipeline de Traitement NLP
Chaque avis passant par Spark subit un nettoyage rigoureux avant prédiction :
- **Normalisation** : Conversion systématique en minuscules.
- **Filtrage de bruit** : Suppression des caractères spéciaux et chiffres via Regex `[^a-z\s]`.
- **Transformation** : Le texte est envoyé dans un `PipelineModel` (TF-IDF + Classifieur) pré-entraîné.

### Mapping des Sentiments
Le modèle renvoie une prédiction numérique convertie dynamiquement :
- **0.0** → 🔴 **Négatif** (Basé sur scores 1-2)
- **1.0** → 🟡 **Neutre** (Basé sur score 3)
- **2.0** → 🟢 **Positif** (Basé sur scores 4-5)

---

## 🐘 Intelligence Layer : Orchestration Airflow

Nous utilisons Airflow non pas comme un simple planificateur, mais comme une **couche d'intelligence réactive**.

| DAG | Schedule | Logique de Déclenchement |
| :--- | :--- | :--- |
| **`bad_buzz_alert`** | Toutes les 15m | **Threshold : 5/20**. Si $\ge$ 5 avis parmi les 20 derniers sont "Négatifs", une alerte de criticité est générée dans `CRITICAL_ALERT.txt`. |
| **`ai_quality_auditor`** | Hebdomadaire | **Audit Humain vs Machine**. Compare le `Score` utilisateur avec le `Sentiment` IA. Si le taux d'erreur dépasse **10%**, le statut passe en `🚨 RÉENTRAÎNEMENT REQUIS`. |
| **`daily_sentiment_digest`** | Quotidien | Génère un rapport HTML complet résumant le volume et le score moyen des dernières 24h. |

---

## 💡 Business Logic : Smart Insights

L'onglet **Smart Insights** du dashboard calcule en temps réel la performance des produits :
- **Satisfaction Rate** : Ratio `(Avis Positifs / Total) * 100`.
- **Top 10 Recommandés** : Produits ayant le taux de satisfaction le plus élevé, filtrés pour avoir au moins **3 avis** (Indice de confiance).
- **Quality Alert (Flops)** : Produits subissant un fort taux de déception textuelle, permettant aux vendeurs d'agir avant que la note moyenne ne chute.

---

## 📊 Dataset

Le jeu de données utilisé pour ce projet est le **Amazon Fine Food Reviews**, disponible sur Kaggle. 
- **Lien du dataset** : [Kaggle - Amazon Fine Food Reviews](https://www.kaggle.com/datasets/snap/amazon-fine-food-reviews)
- **Fichier requis** : Téléchargez `Reviews.csv` et placez-le dans le dossier `data/` à la racine du projet.

---

## 🛠️ Guide d'Installation (A à Z)

### 1. Préparation de l'Environnement
```bash
git clone <votre-url-repo>
cd amazon-sentiment-analysis
cd docker
docker-compose up -d
```
> [!TIP]
> Vérifiez que tous les conteneurs sont lancés via `docker ps`.

### 2. Lancement du Pipeline (Workflow)

#### Étape A : Démarrer le Cerveau (Spark)
```powershell
docker exec -it spark-master spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 src/streaming/streaming_job.py
```

#### Étape B : Lancer l'Interface Web
```powershell
python src/dashboard/app.py
```

#### Étape C : Envoyer les Données (Kafka Producer)
```powershell
python src/producer/producer.py
```

---

## 🔍 Accès aux Services & Maintenance

### Dashboard & Infrastructure UI
- **Dashboard (APP)** : [http://localhost:5000](http://localhost:5000)
- **Apache Airflow** : [http://localhost:8082](http://localhost:8082) (admin/admin)
- **Kafka UI** : [http://localhost:8085](http://localhost:8085)
- **Spark UI** : [http://localhost:8081](http://localhost:8081)

### Commandes Utiles
- **Vider la base de test** : 
  `docker exec -it mongodb mongosh --eval "db.getSiblingDB('amazon').reviews.drop()"`
- **Vérifier les alertes critiques** : `cat reports/CRITICAL_ALERT.txt`

---

## ⚖️ Licence
Distribué sous licence MIT. Voir `LICENSE` pour plus d'informations.
