# bank-fraud-detection-using-Minio-Jyputer-Python-
Le projet consiste à développer un pipeline de données en cinq étapes : génération avec Jupyter, ingestion via MinIO, traitement avec Hive, transformation selon les couches Bronze, Silver et Gold, puis stockage MinIO et PostgreSQL. Cette architecture garantit une gestion organisée et efficace des données, de leur création jusqu'à leur exploitation.




---

# FraudGuard — Détection intelligente de fraude bancaire 

Projet académique complet, version améliorée du pipeline fourni. Il simule un environnement d'analyse bancaire, de la génération des transactions jusqu'au suivi des alertes. **Il ne traite aucune donnée bancaire réelle et ne décide d'aucun blocage automatique.**

## 1. Architecture

```text
                 Générateur Python (NumPy)
                         |
                   BRONZE — CSV brut
                         |
                Spark / Pandas (ETL)
                         |
                  SILVER — Parquet
                         |
              Règles + ML (scikit-learn)
                         |
       GOLD — Transactions, alertes, KPI et évaluation
          |                |                    |
        MinIO         PostgreSQL       fichiers Parquet/CSV
     Data Lake         SQL / BI            |          |
          |                |            Streamlit   FastAPI
      Console          Power BI            |          |
                                      Dashboard     Swagger
```

| Outil | Rôle |
|---|---|
| Python, NumPy | Génération reproductible de 100 000 transactions valides + anomalies qualité |
| Apache Spark | Nettoyage Bronze → Silver via PySpark ; mode Pandas disponible |
| MinIO | Data Lake : archivage par exécution des trois couches |
| scikit-learn | Modèle supervisé HistGradientBoosting + quatre règles métier |
| PostgreSQL | Tables analytiques et vues SQL, connectables à Power BI |
| Power BI Desktop | Rapport décisionnel à créer à partir des exports ou de PostgreSQL |
| Streamlit | Dashboard web interactif, filtres, alertes, comparaison IA |
| FastAPI | API REST locale avec Swagger et pagination |
| Jupyter | Exploration pédagogique par étapes |
| Docker Compose | Déploiement de l'infrastructure |

**Choix de simplification :** un seul pipeline et des fonctions réutilisables, sans recopier le code dans les notebooks. Le faux serveur Hive du projet initial (conteneur Spark en attente) a été remplacé par un vrai entrepôt analytique PostgreSQL. Spark traite le volume local monté ; MinIO archive les sorties en S3-compatible via le SDK Python, sans gestion manuelle de JAR Hadoop. Ce n'est pas un cluster distribué multi-machine ni une architecture temps réel : c'est un pipeline batch local, extensible.

## 2. Arborescence

```text
FraudGuard_BigData/
├── generate_data.py       # Production des données synthétiques
├── clean_data.py          # Nettoyage Pandas ou Spark
├── fraud_detection.py     # Règles, ML, évaluation et Gold
├── publish_data.py        # MinIO + PostgreSQL
├── run_pipeline.py        # Point d'entrée unique
├── dashboard.py           # Dashboard web
├── api.py                 # API REST
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-docker.txt
├── .env.example
├── notebooks/
│   └── 01_pipeline_fraudguard.ipynb
├── powerbi/
│   ├── README.md          # Guide pas-à-pas
│   ├── mesures.dax
│   └── theme.json
├── sql/
│   ├── schema.sql
│   └── analyses.sql
├── tests/
│   └── test_pipeline.py
└── data/                  # Données de démonstration déjà produites
    ├── bronze/
    ├── silver/
    └── gold/
```

## 3. Démarrage rapide sur Windows (CMD)

Décompresser l'archive et se placer dans le dossier FraudGuard_BigData. Python 3.11 recommandé, environ 8 Go de RAM pour le mode léger, 16 Go conseillés pour Docker et Spark. Les installations nécessitent un accès Internet.

### A. Voir le résultat immédiatement (sans Docker)

```bat
python -m venv .venv
.venv\Scripts\activate
python -m pip install -r requirements.txt
streamlit run dashboard.py
```

Ouvrir http://localhost:8501. Les fichiers Gold inclus sont déjà produits à partir de 100 000 transactions. Pour les visualiser dans Power BI sans rien installer d'autre côté pipeline : suivre `powerbi/README.md`.

### B. Reproduire les résultats et tester

```bat
python run_pipeline.py --transactions 100000 --engine pandas
python -m unittest discover -s tests -v
```

Pour consulter l'API, dans un deuxième CMD (en activant le même environnement virtuel) :

```bat
uvicorn api:app --host 127.0.0.1 --port 8000
```

Ouvrir http://localhost:8000/docs puis tester `GET /alerts`, `GET /kpis`, `GET /health`.

### C. Infrastructure Full Big Data (Docker Desktop)

Ouvrir Docker Desktop, attendre le moteur Linux. Depuis CMD dans le projet :

```bat
docker compose version
copy .env.example .env
docker compose --profile jobs build pipeline
docker compose up -d minio postgres dashboard api
docker compose run --rm pipeline
docker compose ps
```

La construction de l'image télécharge Java 17, PySpark et les dépendances Python. Le pipeline par défaut exécute Spark, entraîne le modèle, puis publie les données. Vous pouvez remplacer la dernière commande de traitement par :

```bat
docker compose run --rm pipeline python run_pipeline.py --transactions 100000 --engine spark --publish
```

Les résultats de la dernière exécution sont écrits dans le dossier local `data/`. Actualiser la page du dashboard après la fin du pipeline. La commande suivante permet de republier les résultats sans régénérer les données :

```bat
docker compose run --rm pipeline python publish_data.py
```

### D. Interfaces

| Service | Accès local |
|---|---|
| Streamlit | http://localhost:8501 |
| Swagger / API | http://localhost:8000/docs |
| MinIO Console | http://localhost:9001 |
| PostgreSQL | localhost:5433, base fraudguard |
| Jupyter (optionnel) | http://localhost:8888 |

Les identifiants locaux sont définis dans .env. Modifier les valeurs de démonstration avant tout usage partagé ; les caractères réservés d'une URL doivent être encodés dans le mot de passe PostgreSQL si vous modifiez l'URL. Les ports sont limités à localhost ; l'API et le dashboard ne sont pas authentifiés. Ne pas exposer ce projet sur Internet.

### E. Notebook Jupyter optionnel

```bat
docker compose --profile notebook up -d jupyter
docker compose logs jupyter
```

Copier l'URL avec le token affiché dans les logs, ouvrir le notebook dans le dossier notebooks. Le notebook appelle les mêmes fonctions que les scripts. Il ne publie pas vers MinIO/PostgreSQL par défaut.

### F. Requêtes SQL

```bat
docker compose exec postgres psql -U fraudguard -d fraudguard
```

Dans psql (adapter le nom d'utilisateur si modifié) :

```sql
SELECT * FROM v_kpi_canal;
SELECT strategie, precision, recall, f1 FROM evaluation;
SELECT * FROM v_alertes LIMIT 10;
```

Consulter aussi `sql/analyses.sql`.

### G. Arrêter les services

```bat
docker compose --profile notebook down
```

Les volumes PostgreSQL et MinIO sont conservés. Ne pas ajouter `-v` sauf si vous souhaitez supprimer leurs données.

## 4. Méthodologie

### Bronze

Le générateur utilise une graine fixe (42). Il ajoute des doublons et des lignes invalides pour vérifier le nettoyage. La variable `fraude_reelle` contient le label injecté : 0 = normale ; 1 = fraude simulée. Le montant habituel, les transactions sur 10 minutes et le nouvel appareil sont des attributs **simulés**, non calculés à partir de l'historique d'une banque réelle. Les scénarios de fraude et les règles se recouvrent volontairement ; certaines opérations normales déclenchent une alerte.

### Silver

Conversion des types, contrôle des champs requis, montants positifs, cohérence des soldes, suppression des doublons exacts, exclusion des identifiants contradictoires. Spark et Pandas appliquent les mêmes contrôles métier. Le rapport `qualite.json` permet de vérifier les compteurs. Le fichier Bronze conserve les lignes rejetées.

### Gold

Quatre règles interprétables : montant inhabituel, solde négatif, activité rapide, nouvel appareil avec montant élevé. Le pays est disponible pour analyse descriptive mais ne détermine jamais le risque.

Le ML apprend à partir de variables comportementales, sans utiliser le label, les identifiants ni le scénario comme prédicteurs. Le modèle HistGradientBoosting est entraîné sur environ 60 % des données les plus anciennes ; validation ~20 % pour choisir un seuil F1 ; test ~20 % les plus récentes, sans mélange temporel. Règles : alerte si une règle est déclenchée. ML : alerte si le score dépasse le seuil sélectionné. Hybride : ML OU au moins deux règles déclenchées. Un score de risque est la sortie du modèle multipliée par 100, pas une probabilité calibrée. Les motifs décrivent les règles et le déclenchement IA, pas une explication interne exhaustive du modèle.

Les résultats Gold contiennent toutes les transactions (pas seulement les alertes), donc les taux peuvent être calculés correctement. Les prédictions train/validation servent au reporting de démonstration, mais **seul le test** mesure la généralisation.

## 5. Résultats de l'exécution fournie

Ces résultats viennent d'une exécution testée dans le mode Pandas, sur une simulation, pas d'une banque réelle. Ils peuvent varier légèrement selon les versions des bibliothèques. La comparaison F1 montre que l'hybride améliore le compromis par rapport aux règles seules ; le ML seul a un F1 légèrement supérieur dans cette exécution.

| Mesure | Valeur |
|---|---:|
| Lignes Bronze | 100 700 |
| Lignes invalides | 200 |
| Doublons écartés | 500 |
| Transactions Silver / Gold | 100 000 |
| Alertes hybrides (ensemble du jeu) | 4 114 |
| Taux d'alerte | 4,114 % |

| Test chronologique | Précision | Rappel | F1 | ROC-AUC |
|---|---:|---:|---:|---:|
| Règles | 39,0 % | 71,9 % | 50,5 % | 0,836 |
| ML | 77,2 % | 57,6 % | 66,0 % | 0,950 |
| Hybride | 72,7 % | 59,9 % | 65,7 % | 0,948 |

`data/gold/evaluation.csv` et `resume.json` contiennent les valeurs exactes, la matrice de confusion et les tailles de partition. Un modèle est créé dans `data/models/` à chaque nouvel entraînement ; il n'est pas préchargé dans l'archive pour éviter les incompatibilités de versions de scikit-learn.

## 6. Limites et évolutions

- Le mode léger et les tests unitaires ont été exécutés. Les conteneurs Spark/MinIO/PostgreSQL et l'interface Power BI Desktop doivent être validés sur votre machine, car leur environnement n'était pas disponible pour les exécuter ici.
- Le modèle scikit-learn charge Silver en mémoire : adapté à la démonstration 100 000 transactions ; pour des dizaines de millions, utiliser des features et un modèle distribués (Spark MLlib) et partitionner les données.
- MinIO conserve les exécutions ; PostgreSQL expose la dernière publication. Publication non atomique entre les deux systèmes.
- Pas de Kafka/streaming ni d'Airflow à ce stade : ce sont des évolutions possibles pour traiter un flux et planifier les tâches. Une vraie mise en production exigerait aussi contrôle d'accès, gestion de secrets, audit et surveillance de dérive.
- Les alertes nécessitent une vérification humaine. Les scores calculés sur une simulation ne garantissent aucune performance sur données bancaires réelles.

## 7. Dépannage

- Port occupé : fermer l'autre service, ou modifier le port de gauche dans docker-compose.yml (par exemple 8502:8501 avec le préfixe 127.0.0.1).
- MinIO inaccessible : attendre le démarrage, vérifier `docker compose logs minio`, puis republier.
- PostgreSQL inaccessible : vérifier `docker compose ps` et les identifiants .env ; les identifiants initiaux d'un volume déjà créé ne changent pas automatiquement.
- Mémoire insuffisante : mode Pandas, petit volume (`--transactions 10000`) ou augmenter la RAM Docker.
- Power BI Desktop : choisir le fichier CSV et vérifier les types/paramètres régionaux. Suivre le guide dédié.

