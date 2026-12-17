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

tabelas = ["lh_bronze.dbo.pix_municipio", "lh_silver.dbo.pix_municipio",
           "lh_gold.dbo.dim_municipio", "lh_gold.dbo.fato_pix_mensal"]

for t in tabelas:
    antes = spark.sql(f"DESCRIBE DETAIL {t}").first()["numFiles"]
    spark.sql(f"OPTIMIZE {t} VORDER")
    spark.sql(f"VACUUM {t}")          # retenção padrão: 7 dias
    depois = spark.sql(f"DESCRIBE DETAIL {t}").first()["numFiles"]
    print(f"{t}: {antes} -> {depois} arquivos")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("DESCRIBE HISTORY lh_silver.dbo.pix_municipio").select("version", "timestamp", "operation"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
