import json
import psycopg2
from psycopg2 import sql
from datetime import datetime

class PostgreSQLHandler:
    def __init__(self, server, database, username, password, port=5432):
        self.conn = psycopg2.connect(
            host=server,
            dbname=database,
            user=username,
            password=password,
            port=port
        )
        self.cursor = self.conn.cursor()
        self.table_aliases = {}
        self.created_tables = set()
        print(f"Connected to PostgreSQL database '{database}' on server '{server}'")

    def close(self):
        self.cursor.close()
        self.conn.close()
        print("[INFO] Connection closed.")

    def normalize_table_name(self, parent, child):
        key = f"{child}".lower()
        if key in self.table_aliases:
            return self.table_aliases[key]
        if child in self.created_tables:
            return child
        self.table_aliases[key] = key
        return key

    def infer_sql_type(self, val):
        if isinstance(val, int):
            return "INT"
        elif isinstance(val, float):
            return "REAL"
        elif isinstance(val, bool):
            return "BOOLEAN"
        elif isinstance(val, datetime):
            return "TIMESTAMP"
        elif isinstance(val, str):
            return "TEXT"
        elif isinstance(val, (list, dict)):
            return "JSONB"
        else:
            return "TEXT"

    def ensure_table(self, table, data, parent_fk=None):
        if table in self.created_tables:
            return

        self.cursor.execute("""
            SELECT COUNT(*) FROM information_schema.tables
            WHERE table_name = %s AND table_schema = 'mimiciii'
        """, (table,))
        if self.cursor.fetchone()[0] > 0:
            self.created_tables.add(table)
            return

        columns = []
        has_id = "id" in data or "ID" in data

        for col, val in data.items():
            if col.lower() == "id":
                continue
            sql_type = self.infer_sql_type(val)
            columns.append(sql.SQL(f"{col} {sql_type} NULL"))

        if has_id:
            columns.insert(0, sql.SQL("id INT PRIMARY KEY"))
        else:
            columns.insert(0, sql.SQL("id SERIAL PRIMARY KEY"))

        if parent_fk:
            fk_col = f"{parent_fk}id"
            if fk_col not in data:
                columns.append(sql.SQL(f"{fk_col} INT NULL"))

        create_query = sql.SQL("CREATE TABLE {}.{} ({})").format(
            sql.Identifier('mimiciii'),
            sql.Identifier(table),
            sql.SQL(", ").join(columns)
        )

        print(f"[TABLE] Creating table {table}")
        self.cursor.execute(create_query)
        self.created_tables.add(table)
        print(f"[TABLE] Created {table}")

    def ensure_columns(self, table, data):
        self.cursor.execute("""
            SELECT column_name, is_nullable FROM information_schema.columns
            WHERE table_name = %s AND table_schema = 'mimiciii'
        """, (table,))
        existing_columns = {row[0]: row[1] for row in self.cursor.fetchall()}

        self.cursor.execute("""
            SELECT a.attname FROM pg_index i
            JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = %s::regclass AND i.indisprimary
        """, (f"mimiciii.{table}",))
        primary_keys = {row[0] for row in self.cursor.fetchall()}

        self.cursor.execute("""
            SELECT kcu.column_name FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
            WHERE tc.constraint_type = 'FOREIGN KEY'
            AND tc.table_name = %s AND tc.table_schema = 'mimiciii'
        """, (table,))
        foreign_keys = {row[0] for row in self.cursor.fetchall()}

        for col, val in data.items():
            if col not in existing_columns:
                sql_type = self.infer_sql_type(val)
                alter_query = sql.SQL("ALTER TABLE {}.{} ADD COLUMN {} {} NULL").format(
                    sql.Identifier('mimiciii'),
                    sql.Identifier(table),
                    sql.Identifier(col),
                    sql.SQL(sql_type)
                )
                print(f"[COLUMN] Added {col} to {table}")
                self.cursor.execute(alter_query)

        for col in existing_columns:
            if col not in data and col not in primary_keys and col not in foreign_keys:
                if existing_columns[col] != 'YES':
                    alter_nullable = sql.SQL("ALTER TABLE {}.{} ALTER COLUMN {} DROP NOT NULL").format(
                        sql.Identifier('mimiciii'),
                        sql.Identifier(table),
                        sql.Identifier(col)
                    )
                    print(f"[MODIFY] Made column '{col}' in '{table}' nullable.")
                    self.cursor.execute(alter_nullable)

    def insert_row(self, table, data, pk='id'):
        if not data:
            print(f"[WARNING] No data to insert for table {table}, skipping.")
            return None

        keys = list(data.keys())
        values = [data[k] for k in keys]

        insert_query = sql.SQL("INSERT INTO {}.{} ({}) VALUES ({}) RETURNING {};").format(
            sql.Identifier('mimiciii'),
            sql.Identifier(table),
            sql.SQL(', ').join(map(sql.Identifier, keys)),
            sql.SQL(', ').join(sql.Placeholder() * len(keys)),
            sql.Identifier(pk)
        )
        print(f"[INSERT] {insert_query.as_string(self.cursor)} | {values}")
        self.cursor.execute(insert_query, values)
        row = self.cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def process_document(self, table, doc, parent_id=None, parent_table=None):
        if isinstance(doc, list):
            for item in doc:
                self.process_document(table, item, parent_id, parent_table)
            return

        flat_data = {}
        sub_documents = {}
        multi_values = {}

        for key, val in doc.items():
            if isinstance(val, str) and val.startswith("#") and ":" in val:
                ref_id, _ = val[1:].split(":")
                flat_data[f"{key}"] = int(ref_id)
            elif isinstance(val, dict):
                sub_documents[key] = val
            elif isinstance(val, list):
                multi_values[key] = val
            else:
                flat_data[key] = val

        if parent_id and parent_table:
            flat_data[f"{parent_table}id"] = parent_id

        self.ensure_table(table, flat_data, parent_table)
        self.ensure_columns(table, flat_data)
        current_id = self.insert_row(table, flat_data)

        for sub_table, sub_data in sub_documents.items():
            self.process_document(sub_table, sub_data, current_id, table)

        for field, items in multi_values.items():
            assoc_table = self.normalize_table_name(table, field)
            for item in items:
                if isinstance(item, dict):
                    item[f"{table}id"] = current_id
                    self.process_document(assoc_table, item)
                else:
                    link_data = {field: item, f"{table}id": current_id}
                    self.ensure_table(assoc_table, link_data)
                    self.ensure_columns(assoc_table, link_data)
                    self.insert_row(assoc_table, link_data)

    def process_json_to_sql(self, json_input, root_table):
        data = json_input if isinstance(json_input, list) else json.loads(json_input)
        data = data if isinstance(data, list) else [data]
        for doc in data:
            self.process_document(root_table, doc)
        self.conn.commit()