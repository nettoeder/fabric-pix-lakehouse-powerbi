-- Carga inicial idempotente da tabela de controle (wh_ctrl).
-- Pode rodar várias vezes: só insere as camadas que ainda não existem.
INSERT INTO ctrl.watermark (camada, tabela, coluna_watermark, ultimo_valor, dt_atualizacao)
SELECT v.camada, v.tabela, v.coluna, NULL, SYSUTCDATETIME()
FROM (
    SELECT 'bronze' AS camada, 'pix_municipio' AS tabela, 'AnoMes' AS coluna
    UNION ALL SELECT 'silver', 'pix_municipio',   '_ingested_at'
    UNION ALL SELECT 'gold',   'fato_pix_mensal', '_ingested_at'
) v
WHERE NOT EXISTS (
    SELECT 1 FROM ctrl.watermark w
    WHERE w.camada = v.camada AND w.tabela = v.tabela
);
