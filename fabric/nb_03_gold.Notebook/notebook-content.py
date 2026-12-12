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

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql import functions as F

silver = spark.table("lh_silver.dbo.pix_municipio")

# dimensão: um município por linha + membro desconhecido
dim = (silver
       .filter(F.col("municipio_ibge") != -1)
       .select("municipio_ibge", "municipio", "estado",
               "estado_ibge", "regiao", "sigla_regiao")
       .dropDuplicates(["municipio_ibge"]))

desconhecido = spark.createDataFrame(
    [(-1, "Não informado", "Não informado", -1, "Não informado", "N/I")],
    dim.schema)

dim = dim.unionByName(desconhecido)
dim.write.format("delta").mode("overwrite").saveAsTable("lh_gold.dbo.dim_municipio")

# fato: grão mês x município, só chaves e métricas
fato = silver.drop("municipio", "estado", "estado_ibge",
                   "regiao", "sigla_regiao", "_ingested_at")
fato.write.format("delta").mode("overwrite").saveAsTable("lh_gold.dbo.fato_pix_mensal")

print(dim.count(), fato.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
