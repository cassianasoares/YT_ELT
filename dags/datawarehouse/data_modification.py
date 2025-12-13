import logging
from datawarehouse.data_utils import FIELD_MAP
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)
table = "yt_api"

def insert_rows_batch(cur, conn, schema, rows):
    try:
        fields = FIELD_MAP[schema]

        columns = [
            '"Video_ID"',
            '"Video_Title"',
            '"Upload_Date"',
            '"Video_Views"',
            '"Likes_Count"',
            '"Comments_Count"',
            '"Duration"',
        ]
        if schema == "core":
            columns.append('"Video_Type"')

        query = f"""
            INSERT INTO {schema}.{table} ({", ".join(columns)})
            VALUES %s
        """

        values = []
        for row in rows:
            base_values = [
                row[fields["id"]],
                row[fields["title"]],
                row[fields["date"]],
                safe_int(row[fields["views"]]),
                safe_int(row[fields["likes"]]),
                safe_int(row[fields["comments"]]),
                row[fields["duration"]],
            ]
            extra_values = []
            if schema == "core":
                extra_values = [row["Video_Type"]]

            values.append(tuple(base_values + extra_values))

        execute_values(cur, query, values)
        conn.commit()
        logger.info(f"Inserted {len(rows)} rows into {schema}.{table}")

    except Exception as e:
        logger.error(f"Error inserting batch: {e}")
        raise e


def update_rows_batch(cur, conn, schema, rows):
    try:
        fields = FIELD_MAP[schema]

        set_clauses = [
            '"Video_Title"   = v.video_title',
            '"Video_Views"   = v.video_views::int',
            '"Likes_Count"   = v.likes_count::int',
            '"Comments_Count"= v.comments_count::int',
            '"Duration"      = v.duration',
        ]
        if schema == "core":
            set_clauses.append('"Video_Type" = v.video_type')

        subquery_columns = [
            "video_id",
            "upload_date",
            "video_title",
            "video_views",
            "likes_count",
            "comments_count",
            "duration",
        ]
        if schema == "core":
            subquery_columns.append("video_type")

        query = f"""
            UPDATE {schema}.{table} AS t
            SET {", ".join(set_clauses)}
            FROM (VALUES %s) AS v({", ".join(subquery_columns)})
            WHERE t."Video_ID" = v.video_id
              AND t."Upload_Date" = v.upload_date::timestamp
        """

        values = []
        for row in rows:
            base_values = [
                row[fields["id"]],
                row[fields["date"]],
                row[fields["title"]],
                row[fields["views"]],
                row[fields["likes"]],
                row[fields["comments"]],
                row[fields["duration"]],
            ]
            extra_values = []
            if schema == "core":
                extra_values = [row["Video_Type"]]

            values.append(tuple(base_values + extra_values))

        execute_values(cur, query, values)
        conn.commit()
        logger.info(f"Updated {len(rows)} rows in {schema}.{table}")

    except Exception as e:
        logger.error(f"Error updating batch: {e}")
        raise e

def delete_rows_batch(cur, conn, schema, ids_to_delete):
    try:
        fields = FIELD_MAP[schema]
        id_column = fields["id"]

        query = f"""
            DELETE FROM {schema}.{table}
            WHERE "{id_column}" = ANY(%s)
        """

        cur.execute(query, (list(ids_to_delete),))
        conn.commit()

        logger.info(f"Deleted {len(ids_to_delete)} rows from {schema}.{table}")

    except Exception as e:
        logger.error(f"Error deleting rows for IDs {ids_to_delete} - {e}")
        raise e
    
def safe_int(value):
    try:
        return int(value) if value is not None and value != "" else None
    except (ValueError, TypeError):
        return None