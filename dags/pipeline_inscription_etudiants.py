import csv
import json
import os
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator


DATA_DIR = "/opt/airflow/data"
RAW_FILE = f"{DATA_DIR}/etudiants_raw.csv"
CLEAN_FILE = f"{DATA_DIR}/etudiants_clean.csv"
GROUPES_FILE = f"{DATA_DIR}/affectation_groupes.json"
STATS_FILE = f"{DATA_DIR}/statistiques_etudiants.json"
REPORT_FILE = f"{DATA_DIR}/rapport_inscriptions.txt"


def reception_fichier():
    """
    Simule la reception du fichier des etudiants depuis une source externe.
    Dans un vrai projet, cela pourrait provenir d'un systeme d'inscription
    en ligne, d'une API ou d'un fichier CSV depose sur un serveur.
    """

    os.makedirs(DATA_DIR, exist_ok=True)

    etudiants = [
        ["id_etudiant", "nom", "prenom", "filiere", "note_moyenne", "ville"],
        [1, "ALAMI", "Youssef", "II-BDDC", 14.5, "Casablanca"],
        [2, "BENANI", "Fatima", "II-BDDC", 16.0, "Rabat"],
        [3, "CHAKIR", "Ahmed", "GI", 12.0, "Marrakech"],
        [4, "DAHBI", "Sara", "II-BDDC", 15.5, "Tanger"],
        [5, "EL FASSI", "Karim", "GI", 11.0, "Casablanca"],
        [6, "FAHMI", "Imane", "II-BDDC", 13.5, "Rabat"],
        [7, "GHALI", "Omar", "GI", 17.0, "Fes"],
        [8, "HAJJI", "Nadia", "II-BDDC", 14.0, "Casablanca"],
        [9, "IDRISSI", "Mehdi", "GI", 10.5, "Marrakech"],
        [10, "JALAL", "Amina", "II-BDDC", 18.0, "Rabat"],
    ]

    with open(RAW_FILE, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerows(etudiants)

    print(f"Reception terminee. Fichier cree : {RAW_FILE}")
    print(f"Nombre d'etudiants : {len(etudiants) - 1}")


def stockage_zone_brute():
    """
    Simule le stockage du fichier dans une zone brute (Data Lake).
    Verifie que le fichier existe et affiche ses informations.
    """

    if not os.path.exists(RAW_FILE):
        raise FileNotFoundError("Le fichier des etudiants n'existe pas.")

    taille = os.path.getsize(RAW_FILE)

    print("Stockage dans la zone brute termine.")
    print(f"Fichier brut : {RAW_FILE}")
    print(f"Taille du fichier : {taille} octets")


def validation_fichier():
    """
    Verifie que le fichier existe et que les colonnes attendues
    sont presentes dans le fichier CSV.
    """

    if not os.path.exists(RAW_FILE):
        raise FileNotFoundError("Le fichier des etudiants est introuvable.")

    with open(RAW_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.reader(file)
        header = next(reader)

    colonnes_attendues = ["id_etudiant", "nom", "prenom", "filiere", "note_moyenne", "ville"]

    if header != colonnes_attendues:
        raise ValueError(
            f"Schema incorrect. Attendu : {colonnes_attendues}, Recu : {header}"
        )

    print("Validation terminee avec succes.")
    print(f"Colonnes detectees : {header}")


def nettoyage_donnees():
    """
    Nettoie les donnees : supprime les espaces superflus,
    normalise les noms en majuscules, convertit les types numeriques,
    et filtre les etudiants avec une note invalide.
    """

    lignes_nettoyees = []

    with open(RAW_FILE, mode="r", encoding="utf-8") as input_file:
        reader = csv.DictReader(input_file)

        for row in reader:
            try:
                note = float(row["note_moyenne"])
            except ValueError:
                print(f"Etudiant ignore (note invalide) : {row['nom']} {row['prenom']}")
                continue

            if note < 0 or note > 20:
                print(f"Etudiant ignore (note hors limites) : {row['nom']} {row['prenom']}")
                continue

            lignes_nettoyees.append({
                "id_etudiant": row["id_etudiant"].strip(),
                "nom": row["nom"].strip().upper(),
                "prenom": row["prenom"].strip().title(),
                "filiere": row["filiere"].strip(),
                "note_moyenne": note,
                "ville": row["ville"].strip().title(),
            })

    with open(CLEAN_FILE, mode="w", newline="", encoding="utf-8") as output_file:
        fieldnames = ["id_etudiant", "nom", "prenom", "filiere", "note_moyenne", "ville"]
        writer = csv.DictWriter(output_file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(lignes_nettoyees)

    print(f"Nettoyage termine. {len(lignes_nettoyees)} etudiants valides.")
    print(f"Fichier nettoye : {CLEAN_FILE}")


def affectation_groupes():
    """
    Affecte les etudiants aux groupes en fonction de leur filiere et
    de leur ordre dans la liste. Groupe A pour les premiers, Groupe B
    pour les suivants.
    """

    groupes = {"Groupe_A": [], "Groupe_B": []}
    compteur_filiere = {}

    with open(CLEAN_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for row in reader:
            filiere = row["filiere"]
            compteur_filiere[filiere] = compteur_filiere.get(filiere, 0) + 1

            if compteur_filiere[filiere] % 2 == 1:
                groupe = "Groupe_A"
            else:
                groupe = "Groupe_B"

            groupes[groupe].append({
                "id_etudiant": row["id_etudiant"],
                "nom": row["nom"],
                "prenom": row["prenom"],
                "filiere": filiere,
                "groupe": groupe,
            })

    with open(GROUPES_FILE, mode="w", encoding="utf-8") as file:
        json.dump(groupes, file, indent=4, ensure_ascii=False)

    print("Affectation des groupes terminee.")
    print(f"Groupe A : {len(groupes['Groupe_A'])} etudiants")
    print(f"Groupe B : {len(groupes['Groupe_B'])} etudiants")


def generation_statistiques():
    """
    Calcule des statistiques sur les etudiants :
    - Nombre d'etudiants par filiere
    - Note moyenne par filiere
    - Nombre d'etudiants par ville
    """

    stats = {
        "par_filiere": {},
        "par_ville": {},
        "total_etudiants": 0,
        "note_moyenne_globale": 0.0,
    }

    total_notes = 0.0
    total_count = 0

    with open(CLEAN_FILE, mode="r", encoding="utf-8") as file:
        reader = csv.DictReader(file)

        for row in reader:
            filiere = row["filiere"]
            ville = row["ville"]
            note = float(row["note_moyenne"])

            # Stats par filiere
            if filiere not in stats["par_filiere"]:
                stats["par_filiere"][filiere] = {"count": 0, "total_notes": 0.0}
            stats["par_filiere"][filiere]["count"] += 1
            stats["par_filiere"][filiere]["total_notes"] += note

            # Stats par ville
            stats["par_ville"][ville] = stats["par_ville"].get(ville, 0) + 1

            total_notes += note
            total_count += 1

    # Calculer les moyennes par filiere
    for filiere, data in stats["par_filiere"].items():
        data["moyenne"] = round(data["total_notes"] / data["count"], 2)
        del data["total_notes"]

    stats["total_etudiants"] = total_count
    stats["note_moyenne_globale"] = round(total_notes / total_count, 2) if total_count > 0 else 0

    with open(STATS_FILE, mode="w", encoding="utf-8") as file:
        json.dump(stats, file, indent=4, ensure_ascii=False)

    print("Generation des statistiques terminee.")
    print(f"Total etudiants : {stats['total_etudiants']}")
    print(f"Note moyenne globale : {stats['note_moyenne_globale']}")
    print(f"Statistiques par filiere : {stats['par_filiere']}")
    print(f"Statistiques par ville : {stats['par_ville']}")


def rapport_final():
    """
    Genere un rapport final combinant les affectations de groupes
    et les statistiques des etudiants.
    """

    with open(GROUPES_FILE, mode="r", encoding="utf-8") as file:
        groupes = json.load(file)

    with open(STATS_FILE, mode="r", encoding="utf-8") as file:
        stats = json.load(file)

    with open(REPORT_FILE, mode="w", encoding="utf-8") as report:
        report.write("=" * 50 + "\n")
        report.write("  RAPPORT FINAL - INSCRIPTIONS ETUDIANTS\n")
        report.write("=" * 50 + "\n\n")

        # Section statistiques generales
        report.write("--- Statistiques Generales ---\n\n")
        report.write(f"Total etudiants inscrits : {stats['total_etudiants']}\n")
        report.write(f"Note moyenne globale     : {stats['note_moyenne_globale']}\n\n")

        # Section par filiere
        report.write("--- Statistiques par Filiere ---\n\n")
        for filiere, data in stats["par_filiere"].items():
            report.write(f"  {filiere} : {data['count']} etudiants, moyenne = {data['moyenne']}\n")
        report.write("\n")

        # Section par ville
        report.write("--- Repartition par Ville ---\n\n")
        for ville, count in stats["par_ville"].items():
            report.write(f"  {ville} : {count} etudiant(s)\n")
        report.write("\n")

        # Section affectation des groupes
        report.write("--- Affectation des Groupes ---\n\n")
        for groupe, membres in groupes.items():
            report.write(f"  {groupe} ({len(membres)} etudiants) :\n")
            for etudiant in membres:
                report.write(
                    f"    - {etudiant['nom']} {etudiant['prenom']} ({etudiant['filiere']})\n"
                )
            report.write("\n")

        report.write("=" * 50 + "\n")
        report.write("  FIN DU RAPPORT\n")
        report.write("=" * 50 + "\n")

    print("Rapport final genere avec succes.")
    print(f"Fichier rapport : {REPORT_FILE}")


with DAG(
    dag_id="pipeline_inscription_etudiants",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["mini-projet", "python-operator"],
) as dag:

    reception = PythonOperator(
        task_id="reception_fichier",
        python_callable=reception_fichier,
    )

    stockage = PythonOperator(
        task_id="stockage_zone_brute",
        python_callable=stockage_zone_brute,
    )

    validation = PythonOperator(
        task_id="validation_fichier",
        python_callable=validation_fichier,
    )

    nettoyage = PythonOperator(
        task_id="nettoyage_donnees",
        python_callable=nettoyage_donnees,
    )

    affectation = PythonOperator(
        task_id="affectation_groupes",
        python_callable=affectation_groupes,
    )

    statistiques = PythonOperator(
        task_id="generation_statistiques",
        python_callable=generation_statistiques,
    )

    rapport = PythonOperator(
        task_id="rapport_final",
        python_callable=rapport_final,
    )

    reception >> stockage >> validation >> nettoyage
    nettoyage >> [affectation, statistiques]
    [affectation, statistiques] >> rapport
