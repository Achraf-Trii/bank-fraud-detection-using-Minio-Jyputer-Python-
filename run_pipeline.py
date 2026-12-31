"""Exécute le pipeline Bronze -> Silver -> Gold et la publication facultative."""
import argparse

from clean_data import clean_data
from fraud_detection import detect_fraud
from generate_data import generate_data


# Centralise les trois étapes du projet dans une seule fonction.
def run_pipeline(n=100_000, data_dir="data", engine="pandas", publish=False):
    generate_data(n, data_dir)
    clean_data(data_dir, engine)
    resume = detect_fraud(data_dir)

    # Publie vers les services Docker seulement si l'option est demandée.
    if publish:
        from publish_data import publish_data
        publish_data(data_dir)
    print(f"Gold : {resume['transactions']:,} transactions, {resume['alertes']:,} alertes.")
    return resume


# Récupère les paramètres de lancement (PC léger ou infrastructure Docker).
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--transactions", type=int, default=100_000)
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--engine", choices=["pandas", "spark"], default="pandas")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    run_pipeline(args.transactions, args.data_dir, args.engine, args.publish)
