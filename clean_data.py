"""Nettoyage Bronze -> Silver avec Pandas ou Apache Spark."""
import json
from pathlib import Path

import pandas as pd

# Définit explicitement les colonnes, types et mesures attendus.
NUMERIQUES = ["montant", "ancien_solde", "nouveau_solde", "montant_habituel",
              "transactions_10min", "nouvel_appareil", "fraude_reelle"]
TEXTES = ["id_transaction", "id_client", "pays", "type_transaction", "canal",
          "scenario_fraude"]
COLONNES = TEXTES + ["heure_transaction"] + NUMERIQUES


# Nettoie les lignes et les doublons à l'aide de Pandas (mode léger).
def clean_pandas(source, destination):
    df = pd.read_csv(source, dtype={c: "string" for c in TEXTES})
    df = df[COLONNES].copy()
    df["heure_transaction"] = pd.to_datetime(df["heure_transaction"], errors="coerce")
    for col in NUMERIQUES:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Vérifie la complétude, les domaines et l'identité comptable.
    valide = (
        df.notna().all(axis=1)
        & df[TEXTES].apply(lambda s: s.str.strip().ne("")).all(axis=1)
        & df["montant"].between(0.01, 150_000)
        & df["ancien_solde"].ge(0)
        & df["montant_habituel"].gt(0)
        & df["transactions_10min"].ge(1)
        & df["nouvel_appareil"].isin([0, 1])
        & df["fraude_reelle"].isin([0, 1])
        & ((df["ancien_solde"] - df["montant"] - df["nouveau_solde"]).abs() < 0.015)
    )
    propres = df.loc[valide]
    uniques = propres.drop_duplicates()
    # Écarte toutes les versions d'un identifiant contradictoire.
    silver = uniques.drop_duplicates(subset="id_transaction", keep=False)
    destination.mkdir(parents=True, exist_ok=True)
    silver.to_parquet(destination / "part-00000.parquet", index=False)
    return len(df), len(propres), len(uniques), len(silver)


# Exécute les mêmes contrôles dans Spark, sans collecter les données brutes.
def clean_spark(source, destination):
    from pyspark.sql import SparkSession, functions as F

    # Démarre Spark avec une configuration adaptée à une machine locale.
    spark = (SparkSession.builder.appName("FraudGuard-Silver")
             .master("local[*]").config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.ansi.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        # Lit le CSV et convertit les colonnes vers leurs types métier.
        df = spark.read.option("header", True).csv(str(source)).select(*COLONNES)
        df = df.withColumn("heure_transaction", F.to_timestamp("heure_transaction"))
        for col in NUMERIQUES:
            df = df.withColumn(col, F.col(col).cast("double"))
        total = df.count()

        # Applique les règles de qualité et rejette les enregistrements invalides.
        propres = df.dropna(subset=COLONNES)
        for col in TEXTES:
            propres = propres.filter(F.length(F.trim(F.col(col))) > 0)
        propres = propres.filter(
            F.col("montant").between(0.01, 150_000)
            & (F.col("ancien_solde") >= 0)
            & (F.col("montant_habituel") > 0)
            & (F.col("transactions_10min") >= 1)
            & F.col("nouvel_appareil").isin(0, 1)
            & F.col("fraude_reelle").isin(0, 1)
            & (F.abs(F.col("ancien_solde") - F.col("montant") - F.col("nouveau_solde")) < 0.015)
        ).cache()
        nb_valides = propres.count()

        # Supprime les doublons et les identifiants présentant plusieurs versions.
        uniques = propres.dropDuplicates().cache()
        nb_uniques = uniques.count()
        ids = uniques.groupBy("id_transaction").count().filter("count = 1").select("id_transaction")
        silver = uniques.join(ids, "id_transaction", "inner")
        nb_silver = silver.count()
        silver.write.mode("overwrite").parquet(str(destination))
        return total, nb_valides, nb_uniques, nb_silver
    finally:
        # Ferme la session Spark même si le traitement échoue.
        spark.stop()


# Lance le moteur choisi et sauvegarde le bilan de qualité.
def clean_data(data_dir="data", engine="pandas"):
    base = Path(data_dir)
    if engine not in ("pandas", "spark"):
        raise ValueError("Moteur attendu : pandas ou spark.")
    source = base / "bronze" / "transactions.csv"
    destination = base / "silver" / "transactions"
    destination.parent.mkdir(parents=True, exist_ok=True)

    # Retire uniquement l'ancien résultat Silver en cas de changement de moteur.
    if destination.is_file():
        destination.unlink()
    elif destination.is_dir():
        import shutil
        shutil.rmtree(destination)

    moteur = clean_spark if engine == "spark" else clean_pandas
    total, valides, uniques, silver = moteur(source.resolve(), destination.resolve())
    bilan = {"moteur": engine, "bronze": total, "invalides": total - valides,
             "doublons": valides - uniques, "conflits": uniques - silver,
             "silver": silver}
    (destination.parent / "qualite.json").write_text(
        json.dumps(bilan, indent=2), encoding="utf-8"
    )
    print("Silver :", bilan)
    return bilan
