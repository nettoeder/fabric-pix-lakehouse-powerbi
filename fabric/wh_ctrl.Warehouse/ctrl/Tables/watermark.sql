CREATE TABLE [ctrl].[watermark] (
    [camada]           VARCHAR (20)  NOT NULL,
    [tabela]           VARCHAR (100) NOT NULL,
    [coluna_watermark] VARCHAR (100) NULL,
    [ultimo_valor]     VARCHAR (50)  NULL,
    [dt_atualizacao]   DATETIME2 (6) NULL
);


GO