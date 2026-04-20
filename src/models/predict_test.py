import sys
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

def predict_sample(text):
    # Initialisation Spark
    spark = SparkSession.builder \
        .appName("SentimentInference") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")

    # Chargement du modèle
    model_path = "models/sentiment_model"
    try:
        model = PipelineModel.load(model_path)
    except:
        print(f"❌ Erreur : Impossible de charger le modèle dans {model_path}. Avez-vous lancé l'entraînement ?")
        return

    # Création d'un mini DataFrame pour la prédiction
    data = [(text,)]
    df = spark.createDataFrame(data, ["Text"])

    # Prédiction
    prediction = model.transform(df)
    
    # Récupération du résultat
    res = prediction.select("prediction").collect()[0][0]
    
    labels = {0.0: "🔴 NÉGATIF", 1.0: "🟡 NEUTRE", 2.0: "🟢 POSITIF"}
    print(f"\n📝 Texte : {text}")
    print(f"🤖 Sentiment prédit : {labels.get(res, 'Inconnu')}\n")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        text_to_test = " ".join(sys.argv[1:])
        predict_sample(text_to_test)
    else:
        print("💡 Usage: python src/models/predict_test.py \"votre avis ici\"")
        # Test par défaut
        predict_sample("This product is really good and high quality!")
