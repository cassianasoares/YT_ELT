from datawarehouse.data_utils import get_conn_cursor, close_conn_cursor, create_schema, crate_table, get_videos_ids, FIELD_MAP
from datawarehouse.data_loading import load_data
from datawarehouse.data_modification import insert_rows_batch, update_rows_batch, delete_rows_batch
from datawarehouse.data_transformation import transform_data

import logging
from airflow.decorators import task

logger = logging.getLogger(__name__)
table =  "yt_api"

def process_table(schema, load_func, transform_func=None):
    conn, cur = None, None
    try:
        conn, cur = get_conn_cursor()

        create_schema(schema)
        crate_table(schema)

        table_ids = get_videos_ids(cur, schema)
        rows = load_func(cur)

        rows_to_insert, rows_to_update = [], []
        current_video_ids = set()

        # pega o mapeamento de campos
        fields = FIELD_MAP[schema]

        for row in rows:
            transformed_row = transform_func(row) if transform_func else row
            video_id = transformed_row[fields["id"]]

            current_video_ids.add(video_id)

            if len(table_ids) == 0:
                rows_to_insert.append(transformed_row)
            else:
                if video_id in table_ids:
                    rows_to_update.append(transformed_row)
                else:
                    rows_to_insert.append(transformed_row)

        if rows_to_insert:
            insert_rows_batch(cur, conn, schema, rows_to_insert)

        if rows_to_update:
            update_rows_batch(cur, conn, schema, rows_to_update)

        if schema == "staging":
            ids_in_json = {row[fields["id"]] for row in rows}
            ids_to_delete = set(table_ids) - ids_in_json
        else:  # core
            ids_to_delete = set(table_ids) - current_video_ids

        if ids_to_delete:
            delete_rows_batch(cur, conn, schema, ids_to_delete)

        logger.info(f"{schema} table update completed")

    except Exception as e:
        logger.error(f"An error occurred during the update of {schema} table: {e}")
        raise e
    finally:
        if conn and cur:
            close_conn_cursor(conn, cur)



@task
def staging_table():
    process_table(
        schema="staging",
        load_func=lambda cur: load_data(),
        transform_func=None
    )

@task
def core_table():
    process_table(
        schema="core",
        load_func=lambda cur: cur.execute(f"SELECT * FROM staging.{table};") or cur.fetchall(),
        transform_func=transform_data
    )
