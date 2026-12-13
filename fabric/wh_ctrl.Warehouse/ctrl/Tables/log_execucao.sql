CREATE TABLE [ctrl].[log_execucao] (
    [run_id]      VARCHAR (50)   NULL,
    [pipeline]    VARCHAR (100)  NULL,
    [camada]      VARCHAR (20)   NULL,
    [status]      VARCHAR (20)   NULL,
    [detalhe]     VARCHAR (4000) NULL,
    [dt_registro] DATETIME2 (6)  NULL
);


GO