"""Shared DAG ID, model names and Iceberg connection settings."""

DBT_DAG_ID = "myporto_dbt_iceberg_V5"
CONNECTION = "apache_iceberg_datalake_huggingface"
SILVER = (
    "dim_users", "dim_about", "dim_techstack", "dim_jobdesk",
    "fact_projects", "fact_blog_posts", "fact_certificates", "fact_educations", "fact_experiences",
)
LAYERS = {
    "silver": ("bronze", SILVER),
    "gold": ("silver", (
        "portfolio_summary", "mart_portfolio", "mart_user_engagement",
        "mart_traffic", "mart_technology",
    )),
}


def catalog_properties(conn):
    if conn.conn_type != "iceberg" or not conn.host:
        raise ValueError(f"Periksa tipe dan URI koneksi {CONNECTION}")
    props = dict(conn.extra_dejson or {})
    props.pop("namespace", None)
    props.update(type="rest", uri=conn.host)
    # Match the Bronze DAG. HFAK is an S3 key, not an OAuth client ID.
    if (conn.login or "").startswith("HFAK"):
        if not conn.password:
            raise ValueError("Secret Access Key S3 belum diisi")
        props.update({
            "s3.endpoint": "https://sayidj.s3.hf.co",
            "s3.region": "us-east-1",
            "s3.force-virtual-addressing": "false",
            "s3.access-key-id": conn.login,
            "s3.secret-access-key": conn.password,
        })
    elif conn.login and conn.password:
        props["credential"] = f"{conn.login}:{conn.password}"
    return props
