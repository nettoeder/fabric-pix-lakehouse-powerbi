CREATE PROCEDURE ctrl.usp_atualiza_watermark
    @camada VARCHAR(20),
    @tabela VARCHAR(100),
    @valor  VARCHAR(50)
AS
BEGIN
    UPDATE ctrl.watermark
    SET ultimo_valor = @valor,
        dt_atualizacao = SYSUTCDATETIME()
    WHERE camada = @camada
      AND tabela = @tabela;
END

GO