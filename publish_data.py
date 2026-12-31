"""Publie les trois couches vers MinIO et les tables analytiques vers PostgreSQL."""
import os
from pathlib import Path


# Transfère tous les fichiers de données vers un bucket S3 compatible.
def publish_minio(base):
    from minio import Minio

    # Récupère la configuration sans inscrire de secrets dans le code.
    client = Minio(
        os.environ["MINIO_ENDPOINT"],
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true",
    )
    bucket = os.getenv("MINIO_BUCKET", "fraud-lake")
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    # Stocke chaque exécution dans un préfixe identifié (aucun effacement distant).
    from datetime import datetime, timezone
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    for couche in ("bronze", "silver", "gold"):
        for fichier in (base / couche).rglob("*"):
            if fichier.is_file() and not fichier.name.startswith((".", "_")):
                objet = f"runs/{run_id}/{fichier.relative_to(base).as_posix()}"
                client.fput_object(bucket, objet, str(fichier))
    print(f"MinIO : {bucket}/runs/{run_id}/")


# Alimente PostgreSQL avec la dernière exécution dans une transaction atomique.
def publish_postgres(base):
    import psycopg

    # Initialise les tables et vues destinées aux outils décisionnels.
    sql = (Path(__file__).resolve().parent / "sql" / "schema.sql").read_text(encoding="utf-8")
    # Accepte une URL externe ou des paramètres séparés (sans encoder le mot de passe).
    options = {} if os.getenv("DATABASE_URL") else {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "dbname": os.getenv("POSTGRES_DB", "fraudguard"),
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
    }
    with psycopg.connect(os.getenv("DATABASE_URL", ""), **options) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cur.execute("TRUNCATE transactions, evaluation, kpi_journaliers")

            # Charge le CSV en flux plutôt qu'avec une insertion ligne par ligne.
            fichiers = {
                "transactions": "transactions_scorees.csv",
                "evaluation": "evaluation.csv",
                "kpi_journaliers": "kpi_journaliers.csv",
            }
            for table, fichier in fichiers.items():
                with (base / "gold" / fichier).open("rb") as source:
                    with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)") as copy:
                        while bloc := source.read(1024 * 1024):
                            copy.write(bloc)
    print("PostgreSQL : transactions, evaluation, kpi_journaliers et vues BI.")


# Lance les deux publications après le calcul des résultats.
def publish_data(data_dir="data"):
    base = Path(data_dir)
    publish_minio(base)
    publish_postgres(base)


# Permet de republier les résultats existants sans réentraîner le modèle.
if __name__ == "__main__":
    publish_data(os.getenv("DATA_DIR", "data"))
