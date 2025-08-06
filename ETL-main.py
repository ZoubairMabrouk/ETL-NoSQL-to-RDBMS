from ETL import *
if __name__ == "__main__":
    handler = EnhancedPostgreSQLHandler("localhost","mimic", "odoo", "odoo", port=5432)
    try:
        with open("./data/mimic_full_json.json", "r", encoding="utf-8") as f:
            json_data = f.read()
    except Exception as e:
        print(f"[ERROR] Reading JSON file: {e}")
        exit()


    try:
        handler.integrate_from_json(json_data, root_entity="patients")
    except Exception as e:
        print(f"[ERROR] Processing JSON to SQL: {e}")
        handler.conn.rollback()
    finally:
        handler.close()