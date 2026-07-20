# Codigo download url csv
import os
import requests

# Caminho do proprio script, independente de onde ele for executado
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
# Sobe dois niveis: reference_data -> ingestion -> raiz do projeto
PROJECT_ROOT = os.path.dirname(os.path.dirname(SCRIPT_DIR))

# Pasta para salvar arquivos, sempre relativa a raiz do projeto
output_dir = os.path.join(PROJECT_ROOT, "data", "raw") + os.sep
os.makedirs(output_dir, exist_ok=True)

# Arquivos a serem baixados
airports = requests.get("https://ourairports.com/data/airports.csv")
with open(output_dir + "airports.csv", "wb") as f:
    f.write(airports.content)

airlines = requests.get("https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat")
with open(output_dir + "airlines.dat", "wb") as f:
    f.write(airlines.content)


# Tratamento arquivo .dat para csv e aplicar header
# Valores nulos em arquivos .dat aparecem como a string literal \N (dois caracteres,
# barra invertida + N) em vez de célula vazia — trata isso explicitamente ao ler,
# senão a coluna fica com um monte de strings "\N" em vez de nulos de verdade.

columns = ["airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active"]

with open(output_dir + "airlines.dat", "r", encoding="utf-8") as infile, open(output_dir + "airlines.csv", "w", encoding="utf-8") as outfile:
    outfile.write(",".join(columns) + "\n")
    for line in infile:
        line = line.strip().replace(r"\N", "")
        outfile.write(line + "\n")
