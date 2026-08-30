# CCDA Data Engineering Project

## Overview

This project demonstrates an end-to-end data engineering workflow for processing CCDA-related data using Python, SQL, Hive, and Hadoop.

The project includes data processing scripts, Hive DDL scripts, deduplication processes, and final processed output.

## Project Structure

```text
ccda_project/
│
├── data/
│   └── output/
│       └── final_report_with_header.csv
│
├── scripts/
│   ├── 05.CCDA_RDS_to_Hive_Ref_import.py
│   ├── 06.RDS_to_Hive_Hist_Trans_import.py
│   ├── 08.CCDA_Hb_to_hive_card_details.py
│   ├── 09.CCDA_Hb_to_hive_debit_details.py
│   ├── 10.CCDA_Hb_to_hive_credit_details.py
│   ├── 11.Dedup_CCDA.py
│   ├── 11.dedup_Compaction.py
│   ├── 12.Dedup_CCDA.py
│   └── prepare_delta.py
│
└── sql/
    ├── 04.Hive_L1_DDL_CCDA.txt
    └── 07.CCDA_hive_ddl.hql

## Technologies

### AWS Services
- Amazon EMR
- Amazon RDS

### Big Data & Processing
- Hadoop HDFS
- Apache Hive

### Programming & Database
- Python
- SQL
- HiveQL
- Bash

### Version Control
- Git
- GitHub
