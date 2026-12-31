"""API REST pour intégrer FraudGuard dans une application externe."""
import json
import os
from functools import lru_cache
from pathlib import Path

import pandas as pd
from fastapi import FastAPI, HTTPException, Query

# Initialise l'API et la documentation interactive Swagger.
app = FastAPI(title="FraudGuard API", description="Résultats de simulation bancaire", version="1.0")
GOLD = Path(os.getenv("DATA_DIR", "data")) / "gold"


# Charge les derniers résultats et invalide le cache si le fichier change.
@lru_cache(maxsize=1)
def charger(chemin, modification):
    return pd.read_parquet(chemin)


# Vérifie que le pipeline a produit les fichiers demandés.
def fichier_disponible(nom):
    chemin = GOLD / nom
    if not chemin.exists():
        raise HTTPException(503, "Exécutez le pipeline avant de consulter les résultats.")
    return chemin


# Retourne le statut de l'API et la disponibilité des données.
@app.get("/health")
def health():
    return {"api": "ok", "gold_disponible": (GOLD / "transactions_scorees.parquet").exists()}


# Retourne le résumé de la dernière exécution et ses performances de test.
@app.get("/kpis")
def kpis():
    return json.loads(fichier_disponible("resume.json").read_text(encoding="utf-8"))


# Retourne les alertes avec filtres, tri par score et pagination.
@app.get("/alerts")
def alerts(niveau: str | None = None, canal: str | None = None,
           limite: int = Query(20, ge=1, le=200), offset: int = Query(0, ge=0)):
    chemin = fichier_disponible("transactions_scorees.parquet")
    df = charger(str(chemin), chemin.stat().st_mtime_ns)
    vue = df[df.alerte == 1]
    if niveau:
        vue = vue[vue.niveau_risque == niveau.upper()]
    if canal:
        vue = vue[vue.canal == canal.upper()]
    total = len(vue)
    vue = vue.sort_values(["score_risque", "id_transaction"], ascending=[False, True])
    colonnes = ["id_transaction", "heure_transaction", "canal", "montant",
                "score_risque", "niveau_risque", "motifs"]
    resultats = json.loads(vue.iloc[offset:offset + limite][colonnes].to_json(
        orient="records", date_format="iso"
    ))
    return {"total": total, "offset": offset, "limite": limite, "alertes": resultats}
