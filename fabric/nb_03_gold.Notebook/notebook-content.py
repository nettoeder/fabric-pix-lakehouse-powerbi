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
# META           "id": "2b2d2644-c136-4c20-9999-8ab22fa32cb4"
# META         },
# META         {
# META           "id": "a278f422-98a6-4308-9bc6-9a1d2915116f"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "3c1dc7d7-f025-4ebf-8b12-2b6384df8c55",
# META       "known_warehouses": [
# META         {
# META           "id": "3c1dc7d7-f025-4ebf-8b12-2b6384df8c55",
# META           "type": "Lakewarehouse"
# META         },
# META         {
# META           "id": "29c67b3f-89c0-45f8-8489-a82e6d83a2be",
# META           "type": "Lakewarehouse"
# META         },
# META         {
# META           "id": "c0129461-c160-40ac-ae0b-b144da963ea5",
# META           "type": "Lakewarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

watermark = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

ORIGEM, DIM, FATO = "lh_silver.dbo.pix_municipio", "lh_gold.dbo.dim_municipio", "lh_gold.dbo.fato_pix_mensal"

silver = spark.table(ORIGEM)
novos = silver if not watermark else silver.filter(F.col("_ingested_at") > F.to_timestamp(F.lit(watermark)))
meses = sorted(r[0] for r in novos.select("mes_ref").distinct().collect())
if not meses:
    notebookutils.notebook.exit(json.dumps({"status": "SEM_DADOS", "meses": [], "novo_watermark": watermark}))

lote = silver.filter(F.col("mes_ref").isin(meses))

# dimensão: MERGE (SCD 1), atributos mais recentes de cada município
w = Window.partitionBy("municipio_ibge").orderBy(F.col("mes_ref").desc())
dim_src = (lote.filter(F.col("municipio_ibge") != -1)
    .withColumn("rn", F.row_number().over(w)).filter("rn = 1")
    .select("municipio_ibge", "municipio", "estado", "estado_ibge", "regiao", "sigla_regiao"))
desconhecido = spark.createDataFrame(
    [(-1, "Não informado", "Não informado", -1, "Não informado", "N/I")], dim_src.schema)
dim_src.unionByName(desconhecido).createOrReplaceTempView("dim_src")

spark.sql(f"""
MERGE INTO {DIM} t USING dim_src s
ON t.municipio_ibge = s.municipio_ibge
WHEN MATCHED AND NOT (t.municipio <=> s.municipio AND t.estado <=> s.estado
                      AND t.regiao <=> s.regiao AND t.sigla_regiao <=> s.sigla_regiao)
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

# fato: substitui só os meses afetados
fato = lote.drop("municipio", "estado", "estado_ibge", "regiao", "sigla_regiao", "_ingested_at")
lista = ", ".join(f"DATE'{m}'" for m in meses)
(fato.write.format("delta").mode("overwrite")
   .option("replaceWhere", f"mes_ref IN ({lista})").saveAsTable(FATO))

novo_wm = lote.agg(F.date_format(F.max("_ingested_at"), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()[0]
notebookutils.notebook.exit(json.dumps({"status": "OK", "meses": [str(m) for m in meses], "novo_watermark": novo_wm}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
