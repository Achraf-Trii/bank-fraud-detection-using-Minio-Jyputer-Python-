"""Génération reproductible de transactions bancaires fictives."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd


# Génère des transactions normales et des scénarios de fraude simulés.
def generate_data(n=100_000, data_dir="data", seed=42):
    if n < 500:
        raise ValueError("Choisir au moins 500 transactions.")

    # Initialise le générateur et les profils habituels des clients.
    rng = np.random.default_rng(seed)
    n_clients = max(100, n // 10)
    clients = rng.integers(0, n_clients, n)
    habitudes = rng.lognormal(5.9, 0.8, n_clients).clip(25, 8_000)
    habituel = habitudes[clients].round(2)
    dates = pd.Timestamp("2026-01-01") + pd.to_timedelta(
        rng.integers(0, 90 * 86400, n), unit="s"
    )

    # Crée les comportements habituels, avec des anomalies légitimes possibles.
    montant = habituel * rng.lognormal(0, 0.65, n)
    frequence = rng.poisson(1.2, n) + 1
    appareil = rng.binomial(1, 0.12, n)
    solde = rng.lognormal(8.4, 0.85, n)

    # Injecte environ 5 % de fraudes, avec des comportements qui se recouvrent.
    fraude = rng.binomial(1, 0.05, n)
    scenario = rng.choice(["MONTANT", "RAFALE", "APPAREIL"], n)
    masque = (fraude == 1) & (scenario == "MONTANT")
    montant[masque] *= rng.uniform(2, 12, masque.sum())
    masque = (fraude == 1) & (scenario == "RAFALE")
    frequence[masque] += rng.integers(3, 11, masque.sum())
    masque = (fraude == 1) & (scenario == "APPAREIL")
    appareil[masque] = rng.binomial(1, 0.85, masque.sum())
    montant[masque] *= rng.uniform(1.2, 5, masque.sum())

    # Construit le jeu de données avec soldes cohérents et vérité terrain.
    montant = montant.clip(1, 150_000).round(2)
    solde = solde.round(2)
    df = pd.DataFrame({
        "id_transaction": [f"TRX{i:09d}" for i in range(n)],
        "id_client": [f"CLT{i:07d}" for i in clients],
        "heure_transaction": dates,
        "pays": rng.choice(["Maroc", "France", "Espagne", "Belgique", "Canada"], n),
        "type_transaction": rng.choice(["CB", "VIREMENT", "PAYPAL", "CHEQUE"], n),
        "canal": rng.choice(["MOBILE", "WEB", "AGENCE", "ATM"], n),
        "montant": montant,
        "ancien_solde": solde,
        "nouveau_solde": (solde - montant).round(2),
        "montant_habituel": habituel,
        "transactions_10min": frequence,
        "nouvel_appareil": appareil,
        "fraude_reelle": fraude,
        "scenario_fraude": np.where(fraude == 1, scenario, "NORMAL"),
    })

    # Ajoute des doublons exacts et des lignes invalides pour tester Silver.
    doublons = df.sample(max(1, n // 200), random_state=seed)
    invalides = df.sample(max(1, n // 500), random_state=seed + 1).copy()
    invalides["id_transaction"] = "BAD" + invalides["id_transaction"]
    invalides["montant"] = -10
    bronze = pd.concat([df, doublons, invalides], ignore_index=True)
    bronze = bronze.sample(frac=1, random_state=seed).reset_index(drop=True)

    # Enregistre toutes les données brutes sans modifier les anomalies.
    chemin = Path(data_dir) / "bronze" / "transactions.csv"
    chemin.parent.mkdir(parents=True, exist_ok=True)
    bronze.to_csv(chemin, index=False)
    print(f"Bronze : {len(bronze):,} lignes, dont {n:,} transactions valides.")
    return chemin


# Permet de lancer uniquement la génération depuis le terminal.
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--transactions", type=int, default=100_000)
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()
    generate_data(args.transactions, args.data_dir)
