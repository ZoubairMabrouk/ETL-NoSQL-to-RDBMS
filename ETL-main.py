from ETL import *
if __name__ == "__main__":
    handler = PostgreSQLHandler("localhost", "mimic", "odoo", "odoo", port=5432)
    try:
        with open("./data/mimic_full_json.json", "r", encoding="utf-8") as f:
            json_data = f.read()
    except Exception as e:
        print(f"[ERROR] Reading JSON file: {e}")
        exit()


    try:
        handler.process_json_to_sql(json_data, root_table="patients")
    except Exception as e:
        print(f"[ERROR] Processing JSON to SQL: {e}")
        handler.conn.rollback()
    finally:
        handler.close()