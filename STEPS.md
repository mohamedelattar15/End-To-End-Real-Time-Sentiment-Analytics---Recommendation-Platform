# 📋 Guide de Validation Technique

Ce guide détaille les étapes pour valider le bon fonctionnement de chaque composant du pipeline. Utilisez-le pour débugger ou vérifier votre installation.

---

## 🏗️ Étape 1 : Infrastructure Docker
**Lancement :** `cd docker && docker-compose up -d`
- [ ] **Validation Airflow** : Accéder à [http://localhost:8082](http://localhost:8082) (identifiants: admin/admin).
- [ ] **Validation Kafka UI** : Accéder à [http://localhost:8085](http://localhost:8085) et vérifier que le broker est "Online".
- [ ] **Validation MongoDB** : Vérifier la connexion avec un client (ex: MongoDB Compass) sur le port `27017`.

---

## 🧠 Étape 2 : Modèle ML & Streaming (Spark)
**Lancement :** `docker exec -it spark-master spark-submit ... src/streaming/streaming_job.py`
- [ ] **Logs de démarrage** : Vous devez voir le message `🚀 Spark Streaming JOB démarré...`.
- [ ] **Checkpointing** : Vérifier que le dossier `/tmp/spark_checkpoints_v2` est créé dans le conteneur.
- [ ] **Vérification Mongo** : Après avoir lancé le producteur, exécutez `db.reviews.countDocuments()` dans MongoDB pour voir les chiffres augmenter.

---

## 📡 Étape 3 : Ingestion de Données (Kafka)
**Lancement :** `python src/producer/producer.py`
- [ ] **Connexion** : Vérifier le message `✅ Connecté au broker Kafka sur 127.0.0.1:9093`.
- [ ] **Débit** : Vérifier que les messages défilent dans le terminal (1 message/seconde par défaut).
- [ ] **Intégrité** : Dans Kafka UI, vérifiez que le topic `amazon-reviews` reçoit bien des objets JSON avec les champs `Id`, `ProductId`, `Text`, and `Score`.

---

## 📊 Étape 4 : Visualisation & Recommandations
**Lancement :** `python src/dashboard/app.py`
- [ ] **Accès UI** : Accéder à [http://localhost:5000](http://localhost:5000).
- [ ] **Test Onglet "Live"** : Vérifier que le graphique donut et le flux "Derniers Avis" se mettent à jour automatiquement.
- [ ] **Test Onglet "Insights"** : Vérifier que les tableaux "Top 10" et "Alertes" s'affichent (nécessite au moins 3 avis par produit pour apparaître).

---

## ⛓️ Étape 5 : Automatisation Airflow
**Lancement :** Activer les DAGs dans l'interface Airflow.
- [ ] **Audit Qualité** : Lancer manuellement `ai_quality_auditor` et vérifier la création du fichier `reports/ai_audit_log.txt`.
- [ ] **Rapport Quotidien** : Lancer `daily_sentiment_digest` et vérifier la génération d'un fichier `.html` dans le dossier `reports/`.

---

## 🧹 Maintenance
- **Vider le Dashboard** : 
  `docker exec -it mongodb mongosh --eval "db.getSiblingDB('amazon').reviews.drop()"`
- **Vérifier les logs Spark** : 
  `docker logs -f spark-master`
