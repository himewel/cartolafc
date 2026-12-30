from airflow.providers.apache.hive.hooks.hive import HiveServer2Hook

_HIVE_CONN_ID = "hive_cli_default"


def run_hive_hql(hql: str, **_context) -> None:
    """Execute HiveQL through HiveServer2.

    Hive 4 CLI launches Beeline, which cannot allocate a terminal in Airflow
    task processes. HiveServer2 accepts the same statements without a TTY.
    Trailing semicolons are stripped because HiveServer2 rejects them.
    """
    hook = HiveServer2Hook(hiveserver2_conn_id=_HIVE_CONN_ID)
    statements = hook.split_sql_string(sql=hql, strip_semicolon=True)
    hook.run(statements)
