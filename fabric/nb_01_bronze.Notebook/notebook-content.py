# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d69803e1-e2c3-468a-be08-0b7be18a7a62",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "e2ebd659-883e-4f5a-9d47-728bdfc628a5",
# META       "known_lakehouses": [
# META         {
# META           "id": "d69803e1-e2c3-468a-be08-0b7be18a7a62"
# META         },
# META         {
# META           "id": "a278f422-98a6-4308-9bc6-9a1d2915116f"
# META         },
# META         {
# META           "id": "2b2d2644-c136-4c20-9999-8ab22fa32cb4"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

watermark = ""             # último AnoMes carregado (o pipeline passa)
mes_inicial = "202509"     # usado só quando watermark vier vazio
lookback_meses = 1         # reprocessa o último mês (revisões do BCB)
reprocessar_desde = ""     # ex.: "202503" força recarga a partir desse mês

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json, os, requests
from datetime import datetime, timezone
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql import functions as F

BASE_URL = ("https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/"
            "TransacoesPixPorMunicipio(DataBase=@DataBase)")
TABELA = "lh_bronze.dbo.pix_municipio"

http = requests.Session()
http.mount("https://", HTTPAdapter(max_retries=Retry(
    total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])))

def add_meses(anomes, n):
    t = int(anomes[:4]) * 12 + int(anomes[4:]) - 1 + n
    return f"{t // 12}{t % 12 + 1:02d}"

if reprocessar_desde:
    inicio = reprocessar_desde
elif watermark:
    inicio = add_meses(watermark, 1 - lookback_meses)
else:
    inicio = mes_inicial

# a API devolve todos os meses a partir de "inicio"
r = http.get(BASE_URL, params={"@DataBase": f"'{inicio}'", "$format": "json"}, timeout=300)
r.raise_for_status()
linhas = r.json()["value"]
meses = sorted({str(l["AnoMes"]) for l in linhas})
print(f"a partir de {inicio}: {len(linhas)} linhas, meses {meses}")

arquivo = None
if linhas:
    agora = datetime.now(timezone.utc)
    pasta = f"Files/raw/pix_municipio/dt_extracao={agora:%Y-%m-%d}"
    os.makedirs(f"/lakehouse/default/{pasta}", exist_ok=True)
    arquivo = f"{pasta}/desde_{inicio}_{agora:%H%M%S}.json"
    with open(f"/lakehouse/default/{arquivo}", "w", encoding="utf-8") as f:
        json.dump(linhas, f)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if arquivo:
    df = (spark.read.option("multiLine", True).json(arquivo)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.lit(arquivo)))
    (df.write.format("delta").mode("overwrite")
       .option("replaceWhere", f"AnoMes >= {inicio}")
       .saveAsTable(TABELA))

novo_watermark = meses[-1] if meses else watermark

notebookutils.notebook.exit(json.dumps({
    "status": "OK" if meses else "SEM_DADOS",
    "inicio": inicio,
    "meses": meses,
    "novo_watermark": novo_watermark
}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
