import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lower, regexp_replace
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, NGram, HashingTF, IDF
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

def train_sentiment_model():
    # 1. Initialisation de la Spark Session
    spark = SparkSession.builder \
        .appName("AmazonSentimentTraining") \
        .master("local[*]") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR")
    print("🚀 Spark Session initialisée.")

    # 2. Chargement des données
    data_path = "data/Reviews.csv"
    if not os.path.exists(data_path):
        print(f"❌ Erreur : Le fichier {data_path} est introuvable.")
        return

    print(f"📥 Chargement des données depuis {data_path}...")
    df = spark.read.csv(data_path, header=True, inferSchema=True)

    # 3. Pre-processing et Labellisation (Supervisée)
    print("Preprocessing des labels...")
    df = df.select("Text", "Score").dropna()
    df = df.withColumn("label", 
        when(col("Score") < 3, 0.0)
        .when(col("Score") == 3, 1.0)
        .otherwise(2.0)
    )

    # --- ÉQUILIBRAGE DES CLASSES (Under-sampling) ---
    print("⚖️ Équilibrage des classes pour un modèle plus juste...")
    # On calcule la taille de la classe la plus petite (souvent Neutre ou Négatif)
    fractions = df.select("label").groupBy("label").count().collect()
    min_count = min([row['count'] for row in fractions])
    
    # On crée un dictionnaire de fractions pour l'échantillonnage
    sample_fractions = {row['label']: min_count / row['count'] for row in fractions}
    df = df.sampleBy("label", fractions=sample_fractions, seed=42)
    
    print(f"Dataset équilibré : environ {min_count} exemples par classe.")

    # Nettoyage texte basique
    df = df.withColumn("Text", lower(col("Text")))
    df = df.withColumn("Text", regexp_replace(col("Text"), r"[^a-z\s]", ""))

    # 4. Construction du Pipeline NLP
    print("🛠️ Construction du Pipeline ML (Bigrammes + TF-IDF)...")
    
    # Tokenizer : découpage en mots
    tokenizer = Tokenizer(inputCol="Text", outputCol="words")
    
    # StopWords : retrait des mots vides
    remover = StopWordsRemover(inputCol="words", outputCol="filtered")
    
    # NGram : Capture des bigrammes (ex: "not good")
    ngram = NGram(n=2, inputCol="filtered", outputCol="ngrams")
    
    # HashingTF : Vectorisation (Fréquence des termes)
    hashingTF = HashingTF(inputCol="ngrams", outputCol="rawFeatures", numFeatures=10000)
    
    # IDF : Pondération par importance
    idf = IDF(inputCol="rawFeatures", outputCol="features")
    
    # Classifier : Régression Logistique Multinomiale
    lr = LogisticRegression(maxIter=10, regParam=0.01)

    # Assemblage du Pipeline
    pipeline = Pipeline(stages=[tokenizer, remover, ngram, hashingTF, idf, lr])

    # 5. Entraînement
    print("🏋️ Entraînement du modèle (cela peut prendre quelques minutes)...")
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    
    model = pipeline.fit(train_df)

    # 6. Évaluation
    print("📊 Évaluation des performances...")
    predictions = model.transform(test_df)
    evaluator = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy")
    accuracy = evaluator.evaluate(predictions)
    print(f"✅ Précision (Accuracy) du modèle : {accuracy:.2%}")

    # 7. Sauvegarde du modèle
    model_save_path = "models/sentiment_model"
    print(f"💾 Sauvegarde du modèle dans {model_save_path}...")
    model.write().overwrite().save(model_save_path)
    print("✨ Terminé !")

if __name__ == "__main__":
    train_sentiment_model()
