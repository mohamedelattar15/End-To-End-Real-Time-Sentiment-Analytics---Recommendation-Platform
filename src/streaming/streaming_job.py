from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lower, regexp_replace
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.ml import PipelineModel

def start_streaming_job():
    # 1. Initialisation Spark avec support MongoDB
    # Note: On utilise kafka:9093 (interne) car on tourne dans Docker
    spark = SparkSession.builder \
        .appName("AmazonSentimentStreaming") \
        .config("spark.mongodb.read.connection.uri", "mongodb://mongodb:27017/amazon.reviews") \
        .config("spark.mongodb.write.connection.uri", "mongodb://mongodb:27017/amazon.reviews") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    print("🚀 Spark Streaming JOB démarré...")

    # 2. Définition du schéma JSON provenant de Kafka
    schema = StructType([
        StructField("Id", IntegerType(), True),
        StructField("ProductId", StringType(), True),
        StructField("Text", StringType(), True),
        StructField("Score", IntegerType(), True)
    ])

    # 3. Lecture du flux Kafka
    print("📡 Connexion au topic Kafka 'amazon-reviews'...")
    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", "amazon-reviews") \
        .option("startingOffsets", "earliest") \
        .load()

    # 4. Parsing des données JSON
    parsed_df = kafka_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # 5. Nettoyage du texte (Même logique que l'entraînement)
    clean_df = parsed_df.withColumn("Text_Clean", lower(col("Text")))
    clean_df = clean_df.withColumn("Text_Clean", regexp_replace(col("Text_Clean"), r"[^a-z\s]", ""))

    # 6. Chargement du modèle entraîné
    model_path = "models/sentiment_model"
    print(f"🧠 Chargement du modèle depuis {model_path}...")
    model = PipelineModel.load(model_path)

    # 7. Prédiction du sentiment
    # On renomme 'Text_Clean' en 'Text' temporairement car le modèle attend une colonne 'Text'
    # Mais attention : le modèle a été entraîné sur une colonne nommée "Text"
    # Modifions le DF pour correspondre aux attentes du Pipeline
    prediction_df = model.transform(clean_df.withColumnRenamed("Text", "Original_Text").withColumnRenamed("Text_Clean", "Text"))

    # 8. Formatage des résultats
    final_df = prediction_df.select(
        col("Id"),
        col("ProductId"),
        col("Original_Text").alias("Text"),
        col("Score"),
        when(col("prediction") == 0.0, "Négatif")
        .when(col("prediction") == 1.0, "Neutre")
        .otherwise("Positif").alias("Sentiment")
    )

    # 9. Écriture vers MongoDB en temps réel
    print("💾 Enregistrement des flux dans MongoDB (base: amazon, collection: reviews)...")
    
    query = final_df.writeStream \
        .outputMode("append") \
        .format("mongodb") \
        .option("checkpointLocation", "/tmp/spark_checkpoints_v2") \
        .option("forceDeleteTempCheckpointLocation", "true") \
        .option("database", "amazon") \
        .option("collection", "reviews") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    start_streaming_job()
