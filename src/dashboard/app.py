from flask import Flask, render_template, jsonify
from pymongo import MongoClient

app = Flask(__name__)

# Connexion MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["amazon"]
collection = db["reviews"]

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/data')
def get_data():
    """Route API pour envoyer les données au Dashboard."""
    try:
        # 1. Statistiques globales
        total = collection.count_documents({})
        
        # Répartition des sentiments
        pos = collection.count_documents({"Sentiment": "Positif"})
        neu = collection.count_documents({"Sentiment": "Neutre"})
        neg = collection.count_documents({"Sentiment": "Négatif"})
        
        # Moyenne des scores
        pipeline = [{"$group": {"_id": None, "avg_score": {"$avg": "$Score"}}}]
        avg_result = list(collection.aggregate(pipeline))
        avg_score = round(avg_result[0]['avg_score'], 2) if avg_result else 0
        
        # 2. Les 10 derniers avis
        latest_reviews = list(collection.find().sort("_id", -1).limit(10))
        for r in latest_reviews:
            r['_id'] = str(r['_id'])

        print(f"📊 Dashboard Sync: {total} avis trouvés dans MongoDB")

        return jsonify({
            "total": total,
            "sentiments": {"Positive": pos, "Neutral": neu, "Negative": neg},
            "avg_score": avg_score,
            "latest_reviews": latest_reviews,
            "status": "success"
        })
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)})

@app.route('/api/recommendations')
def get_recommendations():
    """Calcule les tops/flops produits basés sur le sentiment."""
    try:
        # Pipeline d'agrégation MongoDB
        pipeline = [
            {"$group": {
                "_id": "$ProductId",
                "avg_rating": {"$avg": "$Score"},
                "positive_count": {"$sum": {"$cond": [{"$eq": ["$Sentiment", "Positif"]}, 1, 0]}},
                "negative_count": {"$sum": {"$cond": [{"$eq": ["$Sentiment", "Négatif"]}, 1, 0]}},
                "total": {"$sum": 1}
            }},
            # On ne garde que les produits avec au moins 3 avis pour la fiabilité
            {"$match": {"total": {"$gt": 2}}},
            {"$addFields": {
                "satisfaction_rate": {"$round": [{"$multiply": [{"$divide": ["$positive_count", "$total"]}, 100]}, 0]},
                "disappointment_rate": {"$round": [{"$multiply": [{"$divide": ["$negative_count", "$total"]}, 100]}, 0]}
            }}
        ]
        
        results = list(collection.aggregate(pipeline))
        
        # Top 10 Recommandés (Taux de satisfaction max)
        top_recommended = sorted(results, key=lambda x: x['satisfaction_rate'], reverse=True)[:10]
        
        # Top 10 Alertes (Taux de déception max)
        top_alerts = sorted(results, key=lambda x: x['disappointment_rate'], reverse=True)[:10]

        return jsonify({
            "top_recommended": top_recommended,
            "top_alerts": top_alerts,
            "status": "success"
        })
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)})

if __name__ == '__main__':
    print("Dashboard demarre sur http://localhost:5000")
    app.run(debug=True, port=5000)
