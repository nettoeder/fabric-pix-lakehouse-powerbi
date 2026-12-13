CREATE PROCEDURE ctrl.usp_registra_log
    @run_id   VARCHAR(50),
    @pipeline VARCHAR(100),
    @camada   VARCHAR(20),
    @status   VARCHAR(20),
    @detalhe  VARCHAR(4000)
AS
BEGIN
    INSERT INTO ctrl.log_execucao (run_id, pipeline, camada, status, detalhe, dt_registro)
    VALUES (@run_id, @pipeline, @camada, @status, @detalhe, SYSUTCDATETIME());
END

GO