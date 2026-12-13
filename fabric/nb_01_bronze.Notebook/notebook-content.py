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

# PARAMETERS CELL ********************

data_base = "202501"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


"""Extract Pix by municipality from BCB open data API and save the raw JSON."""
import json
import sys
from pathlib import Path

import requests

BASE_URL = (
    "https://olinda.bcb.gov.br/olinda/servico/Pix_DadosAbertos/versao/v1/odata/"
    "TransacoesPixPorMunicipio(DataBase=@DataBase)"
)


def extract(data_base: str, out_dir: Path) -> Path:
    params = {"@DataBase": f"'{data_base}'", "$format": "json"}
    resp = requests.get(BASE_URL, params=params, timeout=180)
    resp.raise_for_status()
    payload = resp.json()
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"pix_municipio_{data_base}.json"
    out.write_text(json.dumps(payload), encoding="utf-8")
    print(f"{len(payload['value'])} rows saved to {out}")
    return out


extract(data_base, Path("/lakehouse/default/Files/raw"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_raw = (spark.read
          .option("multiLine", True)
          .json(f"Files/raw/pix_municipio_{data_base}.json"))

df = (df_raw
      .select(F.explode("value").alias("r"))
      .select("r.*")
      .withColumn("_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit(f"pix_municipio_{data_base}.json")))

df.write.format("delta").mode("overwrite").saveAsTable("pix_municipio")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.table("pix_municipio").printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
