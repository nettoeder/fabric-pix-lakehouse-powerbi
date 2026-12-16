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

watermark = "2026-12-13 03:32:27.901320"   # maior _ingested_at já processado (o pipeline passa)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql import functions as F

ORIGEM = "lh_bronze.dbo.pix_municipio"
DESTINO = "lh_silver.dbo.pix_municipio"

bronze = spark.table(ORIGEM)
novos = bronze if not watermark else bronze.filter(F.col("_ingested_at") > F.to_timestamp(F.lit(watermark)))

meses = sorted(r[0] for r in novos.select("AnoMes").distinct().collect())

if not meses:
    notebookutils.notebook.exit(json.dumps({"status": "SEM_DADOS", "meses": [], "novo_watermark": watermark}))

# reprocessa o mês inteiro de cada mês afetado
lote = bronze.filter(F.col("AnoMes").isin(meses))

silver = (lote
    .select(
        F.to_date(F.col("AnoMes").cast("string"), "yyyyMM").alias("mes_ref"),
        F.col("Estado").alias("estado"),
        F.col("Estado_Ibge").alias("estado_ibge"),
        F.when(F.col("Municipio_Ibge").isNull(), F.lit("Não informado"))
         .otherwise(F.col("Municipio")).alias("municipio"),
        F.coalesce(F.col("Municipio_Ibge"), F.lit(-1)).alias("municipio_ibge"),
        F.col("Regiao").alias("regiao"),
        F.col("Sigla_Regiao").alias("sigla_regiao"),
        F.col("QT_PES_PagadorPF").alias("qt_pessoas_pagadoras_pf"),
        F.col("QT_PES_PagadorPJ").alias("qt_pessoas_pagadoras_pj"),
        F.col("QT_PES_RecebedorPF").alias("qt_pessoas_recebedoras_pf"),
        F.col("QT_PES_RecebedorPJ").alias("qt_pessoas_recebedoras_pj"),
        F.col("QT_PagadorPF").alias("qt_transacoes_pagador_pf"),
        F.col("QT_PagadorPJ").alias("qt_transacoes_pagador_pj"),
        F.col("QT_RecebedorPF").alias("qt_transacoes_recebedor_pf"),
        F.col("QT_RecebedorPJ").alias("qt_transacoes_recebedor_pj"),
        F.col("VL_PagadorPF").cast("decimal(18,2)").alias("vl_pagador_pf"),
        F.col("VL_PagadorPJ").cast("decimal(18,2)").alias("vl_pagador_pj"),
        F.col("VL_RecebedorPF").cast("decimal(18,2)").alias("vl_recebedor_pf"),
        F.col("VL_RecebedorPJ").cast("decimal(18,2)").alias("vl_recebedor_pj"),
        F.col("_ingested_at"),
    )
    .filter(F.col("mes_ref").isNotNull())
)

# qualidade: a chave mes x município tem que ser única
dup = silver.groupBy("mes_ref", "municipio_ibge").count().filter("count > 1").count()
if dup > 0:
    raise ValueError(f"{dup} chaves duplicadas (mes_ref, municipio_ibge) no lote")

lista = ", ".join(f"DATE'{str(m)[:4]}-{str(m)[4:]}-01'" for m in meses)
(silver.write.format("delta").mode("overwrite")
   .option("replaceWhere", f"mes_ref IN ({lista})")
   .saveAsTable(DESTINO))

novo_wm = lote.agg(F.date_format(F.max("_ingested_at"), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()[0]

notebookutils.notebook.exit(json.dumps({
    "status": "OK", "meses": [str(m) for m in meses], "novo_watermark": novo_wm}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
