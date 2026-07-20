from common.spark_session import get_spark_session

TABLE = "bronze.flight_positions"

if __name__ == "__main__":
    spark = get_spark_session()

    print("=== rewrite_data_files ===")
    spark.sql(
        f"CALL nessie.system.rewrite_data_files(table => '{TABLE}')"
    ).show(truncate=False)

    # O catalogo Nessie desabilita GC de arquivos por padrao: como o Nessie
    # usa branches/tags estilo Git, um snapshot pode continuar acessivel a
    # partir de outra branch mesmo que nao esteja mais no historico da main.
    # Habilitamos so pela duracao desta chamada, e desfazemos no final --
    # nunca deixamos essa protecao desligada permanentemente.
    spark.sql(
        f"ALTER TABLE nessie.{TABLE} SET TBLPROPERTIES ('gc.enabled' = 'true')"
    )
    try:
        print("=== expire_snapshots ===")
        spark.sql(
            f"""
            CALL nessie.system.expire_snapshots(
                table => '{TABLE}',
                older_than => TIMESTAMP '2026-07-19 00:00:00.000',
                retain_last => 10
            )
            """
        ).show(truncate=False)
    finally:
        spark.sql(
            f"ALTER TABLE nessie.{TABLE} SET TBLPROPERTIES ('gc.enabled' = 'false')"
        )
