import json
import psycopg2
from psycopg2 import sql, Error
from datetime import datetime
from typing import Dict, List, Any, Optional, Union
import logging
import re

# Configuration du logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("NoSQL-Integration")

class EnhancedPostgreSQLHandler:
    def __init__(self, server: str, database: str, username: str, password: str, port: int = 5432, schema: str = "mimiciii"):
        self.conn = psycopg2.connect(
            host=server,
            dbname=database,
            user=username,
            password=password,
            port=port
        )
        self.conn.autocommit = False
        self.cursor = self.conn.cursor()
        self.schema = schema
        self.schema_version = 1
        self.current_batch = []
        logger.info(f"Connected to PostgreSQL ({server}/{database})")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self) -> None:
        try:
            self.conn.commit()
            self.cursor.close()
            self.conn.close()
            logger.info("Connection closed safely")
        except Error as e:
            logger.error(f"Connection close error: {e}")

    # Règle 1: Normalisation des noms avec gestion des caractères spéciaux
    def normalize_identifier(self, name: str) -> str:
        return re.sub(r'\W+', '_', name).lower()[:63]

    # Règle 2: Typage fort avec gestion des évolutions
    def infer_sql_type(self, val: Any, current_type: Optional[str] = None) -> str:
        type_map = {
            int: "BIGINT",
            float: "DOUBLE PRECISION",
            bool: "BOOLEAN",
            datetime: "TIMESTAMPTZ",
            str: "TEXT"
        }
        
        py_type = type(val)
        new_type = type_map.get(py_type, "TEXT")
        
        # Gestion de l'évolution des types
        if current_type:
            type_evolution = {
                ("INTEGER", "BIGINT"): "BIGINT",
                ("REAL", "DOUBLE PRECISION"): "DOUBLE PRECISION",
                ("TEXT", "JSONB"): "JSONB"
            }
            return type_evolution.get((current_type, new_type), current_type)
        
        return new_type

    # Règle 3: Création adaptative des tables avec versionnage
    def ensure_table(self, table: str, schema_def: Dict[str, str]) -> None:
        normalized_table = self.normalize_identifier(table)
        create_query = sql.SQL("""
            CREATE TABLE IF NOT EXISTS {schema}.{table} (
                id BIGSERIAL PRIMARY KEY,
                {columns},
                valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                valid_to TIMESTAMPTZ DEFAULT 'infinity'
            )
        """).format(
            schema=sql.Identifier(self.schema),
            table=sql.Identifier(normalized_table),
            columns=sql.SQL(',\n').join(
                sql.SQL("{} {}").format(
                    sql.Identifier(col),
                    sql.SQL(dtype)
                ) for col, dtype in schema_def.items()
            )
        )
        
        try:
            self.cursor.execute(create_query)
            self.conn.commit()
            logger.debug(f"Table ensured: {normalized_table}")
        except Error as e:
            self.conn.rollback()
            logger.error(f"Table creation error: {e}")
            raise

    # Règle 4: Gestion évolutive des colonnes
    def evolve_columns(self, table: str, new_schema: Dict[str, str]) -> None:
        normalized_table = self.normalize_identifier(table)
        
        # Détection des changements de schéma
        self.cursor.execute("""
            SELECT column_name, data_type 
            FROM information_schema.columns 
            WHERE table_schema = %s AND table_name = %s
        """, (self.schema, normalized_table))
        
        existing_cols = {row[0]: row[1] for row in self.cursor.fetchall()}
        operations = []
        
        for col, new_type in new_schema.items():
            if col not in existing_cols:
                operations.append(f"ADD COLUMN {col} {new_type}")
            elif existing_cols[col] != new_type:
                # Création d'une nouvelle colonne pour l'historisation
                temp_col = f"{col}_v{self.schema_version}"
                operations.extend([
                    f"ADD COLUMN {temp_col} {new_type}",
                    f"ALTER COLUMN {col} SET DATA TYPE {new_type} USING {col}::{new_type}"
                ])
        
        if operations:
            alter_query = sql.SQL("ALTER TABLE {}.{} {}").format(
                sql.Identifier(self.schema),
                sql.Identifier(normalized_table),
                sql.SQL(', ').join(map(sql.SQL, operations))
            )
            
            try:
                self.cursor.execute(alter_query)
                self.conn.commit()
                self.schema_version += 1
                logger.info(f"Schema evolved for {table}: {operations}")
            except Error as e:
                self.conn.rollback()
                logger.error(f"Schema evolution failed: {e}")

    # Règle 5: Transformation des relations complexes
    def handle_relationships(self, data: Dict[str, Any]) -> Dict[str, Any]:
        transformed = {}
        relationships = {'one_to_many': {}, 'many_to_many': {}}
        
        for key, value in data.items():
            if isinstance(value, list):
                # Règle 5a: Transformation 1-N
                if all(isinstance(item, dict) for item in value):
                    rel_table = f"{key}_items"
                    relationships['one_to_many'][rel_table] = value
                # Règle 5b: Transformation N-N
                elif all(isinstance(item, (int, str)) for item in value):
                    rel_table = f"{key}_mapping"
                    relationships['many_to_many'][rel_table] = value
            elif isinstance(value, dict):
                # Règle 5c: Sous-documents imbriqués
                transformed[f"{key}_id"] = self.process_document(key, value)
            else:
                transformed[key] = value
        
        return transformed, relationships

    # Règle 6: Insertion par batch avec gestion de version
    def flush_batch(self) -> None:
        if not self.current_batch:
            return
            
        try:
            table, records = self.current_batch.pop()
            columns = records[0].keys()
            
            insert_query = sql.SQL("INSERT INTO {}.{} ({}) VALUES {}").format(
                sql.Identifier(self.schema),
                sql.Identifier(table),
                sql.SQL(', ').join(map(sql.Identifier, columns)),
                sql.SQL(', ').join(
                    sql.SQL("({})").format(sql.SQL(', ').join(sql.Placeholder() * len(columns)))
                    for _ in records
                )
            )
            
            flat_values = [item for record in records for item in record.values()]
            self.cursor.execute(insert_query, flat_values)
            self.conn.commit()
            logger.info(f"Inserted {len(records)} rows into {table}")
        except Error as e:
            self.conn.rollback()
            logger.error(f"Batch insert failed: {e}")

    # Algorithme principal d'intégration
    def process_document(self, entity: str, data: Union[Dict, List], parent_id: Optional[int] = None) -> Optional[int]:
        """Transforme et intègre un document NoSQL dans le schéma relationnel"""
        
        # Cas 1: Gestion des listes racines
        if isinstance(data, list):
            return [self.process_document(entity, item) for item in data]
        
        # Cas 2: Transformation des relations
        transformed_data, relationships = self.handle_relationships(data)
        
        # Cas 3: Ajout de la référence parentale
        if parent_id:
            transformed_data[f"{entity}_id"] = parent_id
        
        # Cas 4: Inférence du schéma
        schema_def = {
            col: self.infer_sql_type(val) 
            for col, val in transformed_data.items()
        }
        
        # Cas 5: Évolution du schéma
        normalized_entity = self.normalize_identifier(entity)
        self.ensure_table(normalized_entity, schema_def)
        self.evolve_columns(normalized_entity, schema_def)
        
        # Cas 6: Insertion des données
        self.current_batch.append((normalized_entity, [transformed_data]))
        if len(self.current_batch) >= 100:  # Batch size
            self.flush_batch()
        
        # Cas 7: Gestion des relations
        for rel_table, items in relationships['one_to_many'].items():
            for item in items:
                self.process_document(rel_table, item, parent_id)
                
        for rel_table, ids in relationships['many_to_many'].items():
            mapping_data = [{"source_id": parent_id, "target_id": id_} for id_ in ids]
            self.current_batch.append((rel_table, mapping_data))
        
        # Retourne l'ID pour les références
        return transformed_data.get('id')

    # Point d'entrée principal
    def integrate_from_json(self, json_data: Union[str, dict], root_entity: str = "root") -> None:
        try:
            data = json.loads(json_data) if isinstance(json_data, str) else json_data
            self.process_document(root_entity, data)
            self.flush_batch()  # Flush final
            logger.success("Integration completed successfully")
        except Exception as e:
            self.conn.rollback()
            logger.critical(f"Integration failed: {e}")
            raise