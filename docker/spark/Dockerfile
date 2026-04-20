FROM bitnamilegacy/spark:3.5.0

USER root

# Installation de numpy pour PySpark ML
RUN pip install numpy

# On repasse à l'utilisateur non-root par sécurité (Bitnami utilise 1001)
USER 1001
