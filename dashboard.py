"""Dashboard interactif Streamlit : supervision des données et alertes."""
import os
from pathlib import Path

import pandas as pd
import streamlit as st

# Configure une interface claire, en français, adaptée aux grands écrans.
st.set_page_config(page_title="FraudGuard | Centre de surveillance", page_icon="🛡️",
                   layout="wide")
st.title("FraudGuard — Centre de surveillance")
st.caption("Démonstration sur données bancaires synthétiques • Alertes à vérifier, pas des fraudes confirmées.")

# Charge les résultats Gold et les mesures du test chronologique.
base = Path(os.getenv("DATA_DIR", "data"))
gold = base / "gold"
if not (gold / "transactions_scorees.parquet").exists():
    st.info("Exécutez d’abord : python run_pipeline.py")
    st.stop()


# Met en cache les résultats et actualise le cache lorsque le fichier change.
@st.cache_data
def charger(chemin, modification):
    return pd.read_parquet(chemin)


source = gold / "transactions_scorees.parquet"
df = charger(str(source), source.stat().st_mtime_ns)
df["date_transaction"] = pd.to_datetime(df["date_transaction"]).dt.date

# Définit les filtres communs à tous les indicateurs opérationnels.
st.sidebar.header("Filtres")
dates = st.sidebar.date_input("Période", (df.date_transaction.min(), df.date_transaction.max()))
canaux = st.sidebar.multiselect("Canaux", sorted(df.canal.unique()),
                               default=sorted(df.canal.unique()))
partitions = st.sidebar.multiselect("Partitions", ["train", "validation", "test"],
                                   default=["train", "validation", "test"])
if len(dates) == 2:
    debut, fin = dates
else:
    debut = fin = dates[0] if dates else df.date_transaction.min()
vue = df[df.date_transaction.between(debut, fin) & df.canal.isin(canaux)
         & df.partition.isin(partitions)]
alertes = vue[vue.alerte == 1]

# Présente les KPI sur la population sélectionnée par les filtres.
c1, c2, c3, c4 = st.columns(4)
c1.metric("Transactions", f"{len(vue):,}".replace(",", " "))
c2.metric("Alertes", f"{len(alertes):,}".replace(",", " "))
c3.metric("Taux d'alerte", f"{100 * len(alertes) / max(len(vue), 1):.2f} %")
c4.metric("Montant signalé", f"{alertes.montant.sum():,.0f} €")

# Organise les pages de suivi, d'investigation et d'évaluation.
suivi, investigation, ia, qualite = st.tabs(["Vue globale", "Alertes", "Performance IA", "Qualité"])
with suivi:
    if vue.empty:
        st.warning("Aucune transaction pour ces filtres.")
    else:
        # Affiche la tendance quotidienne et compare les canaux.
        gauche, droite = st.columns(2)
        with gauche:
            st.subheader("Volume des transactions")
            quotidien = vue.groupby("date_transaction").size()
            st.line_chart(quotidien, y_label="Transactions")
            st.subheader("Volume et alertes par canal")
            canal = vue.groupby("canal").agg(transactions=("id_transaction", "count"),
                                            alertes=("alerte", "sum"))
            st.bar_chart(canal)
        with droite:
            st.subheader("Alertes quotidiennes")
            st.line_chart(vue.groupby("date_transaction")["alerte"].sum(), y_label="Alertes")
            st.subheader("Taux d'alerte par canal (%)")
            taux = 100 * vue.groupby("canal")["alerte"].mean()
            st.bar_chart(taux, y_label="%")

with investigation:
    # Aide l'analyste à identifier les cas prioritaires et les raisons associées.
    st.subheader("File d'investigation")
    niveaux = st.multiselect("Niveau de risque", ["CRITIQUE", "ELEVE"],
                             default=["CRITIQUE", "ELEVE"])
    selection = alertes[alertes.niveau_risque.isin(niveaux)].sort_values(
        ["score_risque", "montant"], ascending=False
    )
    champs = ["id_transaction", "heure_transaction", "canal", "montant",
              "score_risque", "niveau_risque", "motifs"]
    st.dataframe(selection[champs], hide_index=True, use_container_width=True)
    st.download_button("Exporter les alertes sélectionnées", selection.to_csv(index=False),
                       "alertes_filtrees.csv", "text/csv")

with ia:
    # Affiche des métriques globales hors entraînement, indépendantes des filtres.
    st.subheader("Comparaison sur le jeu de test")
    st.caption("Résultats synthétiques ; les filtres opérationnels ne modifient pas cette évaluation.")
    mesures = pd.read_csv(gold / "evaluation.csv").set_index("strategie")
    st.bar_chart(mesures[["precision", "recall", "f1"]])
    st.dataframe(mesures.round(3), use_container_width=True)
    approche = st.selectbox("Matrice de confusion", mesures.index, index=2)
    m = mesures.loc[approche]
    matrice = pd.DataFrame([[int(m.tn), int(m.fp)], [int(m.fn), int(m.tp)]],
                           index=["Normal réel", "Fraude simulée"],
                           columns=["Normal prédit", "Alerte prédite"])
    st.table(matrice)
    st.caption("Le score IA n'est pas une probabilité calibrée de fraude réelle.")

with qualite:
    # Présente le bilan Bronze/Silver et les informations de reproductibilité.
    st.subheader("Contrôles qualité")
    import json
    fichier = base / "silver" / "qualite.json"
    if fichier.exists():
        bilan = json.loads(fichier.read_text(encoding="utf-8"))
        cols = st.columns(4)
        for col, titre, cle in zip(cols, ["Bronze", "Invalides", "Doublons", "Silver"],
                                    ["bronze", "invalides", "doublons", "silver"]):
            col.metric(titre, bilan[cle])
        st.write("Moteur :", bilan["moteur"], "• Identifiants conflictuels :", bilan["conflits"])
    else:
        st.info("Bilan qualité non disponible.")
    st.json(json.loads((gold / "resume.json").read_text(encoding="utf-8")),
            expanded=False)
