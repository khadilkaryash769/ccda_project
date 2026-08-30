from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


PROJECT_DIR = "/home/hadoop/ccda_project"
SCRIPTS_DIR = f"{PROJECT_DIR}/scripts"


with DAG(
    dag_id="ccda_data_pipeline",
    start_date=datetime(2026, 8, 30),
    schedule=None,
    catchup=False,
    tags=["ccda", "data-engineering", "hive", "emr"],
) as dag:

    rds_to_hive_ref = BashOperator(
        task_id="rds_to_hive_reference",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/05.CCDA_RDS_to_Hive_Ref_import.py"
        ),
    )

    rds_to_hive_history = BashOperator(
        task_id="rds_to_hive_history",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/06.RDS_to_Hive_Hist_Trans_import.py"
        ),
    )

    card_details = BashOperator(
        task_id="load_card_details",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/08.CCDA_Hb_to_hive_card_details.py"
        ),
    )

    debit_details = BashOperator(
        task_id="load_debit_details",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/09.CCDA_Hb_to_hive_debit_details.py"
        ),
    )

    credit_details = BashOperator(
        task_id="load_credit_details",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/10.CCDA_Hb_to_hive_credit_details.py"
        ),
    )

    dedup_ccda = BashOperator(
        task_id="dedup_ccda",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/11.Dedup_CCDA.py"
        ),
    )

    dedup_compaction = BashOperator(
        task_id="dedup_compaction",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/11.dedup_Compaction.py"
        ),
    )

    final_dedup = BashOperator(
        task_id="final_dedup_ccda",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/12.Dedup_CCDA.py"
        ),
    )

    prepare_delta = BashOperator(
        task_id="prepare_delta",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"python3 {SCRIPTS_DIR}/prepare_delta.py"
        ),
    )

    rds_to_hive_ref >> rds_to_hive_history

    rds_to_hive_history >> [
        card_details,
        debit_details,
        credit_details,
    ]

    [
        card_details,
        debit_details,
        credit_details,
    ] >> dedup_ccda

    dedup_ccda >> dedup_compaction >> final_dedup >> prepare_delta
