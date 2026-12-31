"""Détection hybride : règles métier + machine learning supervisé."""
import json
import os
from pathlib import Path

# Limite les threads ML pour éviter de saturer un PC portable.
os.environ.setdefault("OMP_NUM_THREADS", "4")

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import (accuracy_score, average_precision_score,
                             confusion_matrix, f1_score, precision_score,
                             recall_score, roc_auc_score)

# Liste les variables utilisées par l'IA (sans label ni identifiant).
FEATURES = ["log_montant", "ratio_montant", "solde_negatif",
            "transactions_10min", "nouvel_appareil", "heure_sin", "heure_cos"]
REGLES = {
    "r_montant": "Montant inhabituel", "r_solde": "Solde négatif",
    "r_frequence": "Activité rapide", "r_appareil": "Nouvel appareil + montant élevé",
}


# Calcule les variables comportementales et les quatre règles explicables.
def enrichir(df):
    df = df.copy()
    df["heure_transaction"] = pd.to_datetime(df["heure_transaction"])
    heure = df["heure_transaction"].dt.hour
    df["date_transaction"] = df["heure_transaction"].dt.date
    df["log_montant"] = np.log1p(df["montant"])
    df["ratio_montant"] = df["montant"] / df["montant_habituel"]
    df["solde_negatif"] = (df["nouveau_solde"] < 0).astype(int)
    df["heure_sin"] = np.sin(2 * np.pi * heure / 24)
    df["heure_cos"] = np.cos(2 * np.pi * heure / 24)

    # Identifie les signaux de risque sans utiliser la nationalité ni le pays.
    df["r_montant"] = (df["ratio_montant"] >= 4).astype(int)
    df["r_solde"] = df["solde_negatif"]
    df["r_frequence"] = (df["transactions_10min"] >= 6).astype(int)
    df["r_appareil"] = ((df["nouvel_appareil"] == 1) & (df["ratio_montant"] >= 2.5)).astype(int)
    df["nb_regles"] = df[list(REGLES)].sum(axis=1)
    return df


# Mesure les résultats d'une stratégie sur le jeu de test uniquement.
def evaluer(y, prediction, score):
    tn, fp, fn, tp = confusion_matrix(y, prediction, labels=[0, 1]).ravel()
    return {
        "accuracy": float(accuracy_score(y, prediction)),
        "precision": float(precision_score(y, prediction, zero_division=0)),
        "recall": float(recall_score(y, prediction, zero_division=0)),
        "f1": float(f1_score(y, prediction, zero_division=0)),
        "roc_auc": float(roc_auc_score(y, score)),
        "average_precision": float(average_precision_score(y, score)),
        "tn": int(tn), "fp": int(fp), "fn": int(fn), "tp": int(tp),
    }


# Prépare Gold, entraîne le modèle et compare règles, IA et détection hybride.
def detect_fraud(data_dir="data"):
    base = Path(data_dir)
    gold = base / "gold"
    gold.mkdir(parents=True, exist_ok=True)

    # Charge Silver et trie par date afin de tester sur les transactions futures.
    df = pd.read_parquet(base / "silver" / "transactions")
    df = enrichir(df).sort_values(["heure_transaction", "id_transaction"]).reset_index(drop=True)
    if len(df) < 500:
        raise ValueError("Au moins 500 transactions valides sont nécessaires.")
    n = len(df)
    # Empêche les égalités d'horodatage de traverser les frontières temporelles.
    dates = df["heure_transaction"]
    debut_val = dates.iloc[int(n * .60)]
    debut_test = dates.iloc[int(n * .80)]
    train = dates < debut_val
    val = (dates >= debut_val) & (dates < debut_test)
    test = dates >= debut_test
    df["partition"] = np.select([train, val], ["train", "validation"], default="test")
    X, y = df[FEATURES], df["fraude_reelle"].astype(int)
    if any(y[m].nunique() < 2 for m in (train, val, test)):
        raise ValueError("Chaque partition doit contenir des transactions normales et frauduleuses.")

    # Entraîne un modèle compact, adapté aux données déséquilibrées.
    model = HistGradientBoostingClassifier(
        max_iter=100, max_leaf_nodes=15, learning_rate=0.1, random_state=42
    )
    model.fit(X[train], y[train])
    probabilites = model.predict_proba(X)[:, 1]

    # Choisit le seuil hybride sur validation, sans consulter le test.
    seuils = np.arange(0.05, 0.96, 0.05)
    regle_forte = df["nb_regles"].ge(2).to_numpy()
    seuil = float(max(seuils, key=lambda s: f1_score(
        y[val], (probabilites[val] >= s) | regle_forte[val], zero_division=0
    )))
    # Produit les prédictions et conserve toutes les raisons déclenchées.
    pred_regles = df["nb_regles"].ge(1).to_numpy()
    pred_ml = probabilites >= seuil
    hybride = pred_ml | regle_forte
    df["score_risque"] = (probabilites * 100).round(2)
    df["alerte"] = hybride.astype(int)
    df["alerte_regles"] = pred_regles.astype(int)
    df["alerte_ml"] = pred_ml.astype(int)
    df["niveau_risque"] = np.select(
        [hybride & ((probabilites >= 0.8) | regle_forte), hybride],
        ["CRITIQUE", "ELEVE"], default="NORMAL"
    )
    df["motifs"] = [
        " | ".join([REGLES[col] for col, present in zip(REGLES, ligne) if present]
                   + (["Score IA"] if ml else [])) or "Aucun signal"
        for ligne, ml in zip(df[list(REGLES)].to_numpy(), pred_ml)
    ]

    # Évalue uniquement les observations non utilisées pour le modèle ou le seuil.
    # ROC-AUC hybride utilise le score de décision correspondant à la règle OU.
    score_hybride = np.maximum(probabilites, regle_forte.astype(float))
    mesures = {
        "Regles": evaluer(y[test], pred_regles[test], df.loc[test, "nb_regles"]),
        "ML": evaluer(y[test], pred_ml[test], probabilites[test]),
        "Hybride": evaluer(y[test], hybride[test], score_hybride[test]),
    }
    metrics = pd.DataFrame.from_dict(mesures, orient="index").rename_axis("strategie")
    metrics.reset_index().to_csv(gold / "evaluation.csv", index=False)

    # Exporte la table complète pour Power BI, et non uniquement les alertes.
    colonnes = ["id_transaction", "id_client", "heure_transaction", "date_transaction",
                "pays", "type_transaction", "canal", "montant", "ancien_solde",
                "nouveau_solde", "montant_habituel", "transactions_10min", "nouvel_appareil",
                "fraude_reelle", "scenario_fraude", "partition", "score_risque", "alerte",
                "niveau_risque", "motifs", "nb_regles", "alerte_regles", "alerte_ml", *REGLES]
    resultats = df[colonnes].copy()
    # Harmonise les entiers entre les moteurs Pandas et Spark.
    for col in ["transactions_10min", "nouvel_appareil", "fraude_reelle"]:
        resultats[col] = resultats[col].astype(int)
    resultats.to_parquet(gold / "transactions_scorees.parquet", index=False)
    resultats.to_csv(gold / "transactions_scorees.csv", index=False)
    resultats[resultats["alerte"] == 1].to_csv(gold / "alertes.csv", index=False)

    # Construit une synthèse quotidienne exploitable en SQL et en BI.
    jours = resultats.groupby("date_transaction").agg(
        transactions=("id_transaction", "count"), alertes=("alerte", "sum"),
        fraudes_simulees=("fraude_reelle", "sum"), montant_total=("montant", "sum")
    ).reset_index()
    jours.to_csv(gold / "kpi_journaliers.csv", index=False)

    # Sauvegarde les paramètres, les effectifs et le modèle réutilisable.
    resume = {"transactions": n, "alertes": int(hybride.sum()),
              "fraudes_simulees": int(y.sum()), "seuil_ml": round(seuil, 2),
              "train": int(train.sum()), "validation": int(val.sum()), "test": int(test.sum()),
              "debut_validation": str(debut_val), "debut_test": str(debut_test),
              "test_positifs": int(y[test].sum()), "metriques_test": mesures}
    (gold / "resume.json").write_text(json.dumps(resume, indent=2), encoding="utf-8")
    model_dir = base / "models"
    model_dir.mkdir(exist_ok=True)
    joblib.dump({"model": model, "features": FEATURES, "threshold": seuil},
                model_dir / "fraud_model.joblib")
    print(metrics[["precision", "recall", "f1", "roc_auc", "fp", "fn"]].round(3))
    return resume
