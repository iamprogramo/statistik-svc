import os
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from datetime import datetime


class SensorStatisticUpdater:
    def __init__(self, engine):
        self.engine = engine
        self.sensor_columns = {
            "gps": ["delta_n", "delta_e", "delta_h"],
        }

    def run(self, only_update_existing=False):
        with self.engine.begin() as conn:
            print(
                f"\n⏱️ Running check at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
            )
            for table_prefix, variables in self.sensor_columns.items():
                table_name = f"{table_prefix}_statistic"
                for field in variables:
                    avg_col = f"average_{field}"
                    min_col = f"min_{field}"
                    max_col = f"max_{field}"

                    query = text(
                        f"""
                        SELECT DISTINCT ON (sensor_name)
                            sensor_name,
                            {avg_col}, {min_col}, {max_col}, local_datetime
                        FROM {table_name}
                        WHERE {avg_col} IS NOT NULL
                        ORDER BY sensor_name, local_datetime DESC
                        """
                    )

                    try:
                        rows = conn.execute(query).mappings().fetchall()

                        for row in rows:
                            sensor_type = row["sensor_name"]
                            avg_val = row[avg_col]
                            min_val = row[min_col]
                            max_val = row[max_col]
                            local_dt = row["local_datetime"]

                            print(
                                f"  ➤ {table_name}.{field} | {local_dt} | avg:{avg_val}, min:{min_val}, max:{max_val}"
                            )

                            if avg_val is None or min_val is None or max_val is None:
                                print("⚠️ Data kosong, tidak dilakukan update.")
                                continue

                            check_sql = text(
                                """
                                SELECT id, last_data_datetime FROM sensor_list
                                WHERE LOWER(sensor_type_code) = LOWER(:stype) AND LOWER(channel_code) = LOWER(:channel)
                                """
                            )
                            existing = conn.execute(
                                check_sql, {"stype": sensor_type, "channel": field}
                            ).fetchone()

                            if existing:
                                if only_update_existing:
                                    last_dt = existing[1]
                                    if last_dt and local_dt == last_dt:
                                        print(
                                            f"⏩ Lewatkan {sensor_type}/{field} karena data sama ({local_dt}) == last ({last_dt})"
                                        )
                                        continue

                                update_sql = text(
                                    """
                                    UPDATE sensor_list SET
                                        last_data_datetime = :dt,
                                        min_10_minute = :minval,
                                        max_10_minute = :maxval,
                                        average_10_minute = :avgval
                                    WHERE LOWER(sensor_type_code) = LOWER(:stype)
                                        AND LOWER(channel_code) = LOWER(:channel)
                                    """
                                )
                                result = conn.execute(
                                    update_sql,
                                    {
                                        "dt": local_dt,
                                        "minval": min_val,
                                        "maxval": max_val,
                                        "avgval": avg_val,
                                        "stype": sensor_type,
                                        "channel": field,
                                    },
                                )
                                if result.rowcount:
                                    print(
                                        f"  ✅ UPDATE: {sensor_type}/{field} @ {local_dt}"
                                    )
                                else:
                                    print(
                                        f"  ⚠️ Tidak ada yang terupdate: {sensor_type}/{field}"
                                    )
                            else:
                                if not only_update_existing:
                                    insert_sql = text(
                                        """
                                        INSERT INTO sensor_list (
                                            sensor_type_code, channel_code,
                                            last_data_datetime, min_10_minute, max_10_minute, average_10_minute,
                                            brand, manufacture, unit, freq_hz,
                                            install_datetime, sensor_group_code, sensor_group_name
                                        ) VALUES (
                                            :stype, :channel, :dt, :minval, :maxval, :avgval,
                                            'UNKNOWN', 'UNKNOWN', '-', 0,
                                            :dt, 'UNKNOWN', 'UNKNOWN'
                                        )
                                        """
                                    )
                                    conn.execute(
                                        insert_sql,
                                        {
                                            "stype": sensor_type,
                                            "channel": field,
                                            "dt": local_dt,
                                            "minval": min_val,
                                            "maxval": max_val,
                                            "avgval": avg_val,
                                        },
                                    )
                                    print(
                                        f"  🆕 INSERT: {sensor_type}/{field} @ {local_dt}"
                                    )
                                else:
                                    print(
                                        f"  🚫 Lewatkan INSERT: {sensor_type}/{field} karena only_update_existing=True"
                                    )
                    except Exception as e:
                        print(f"❌ ERROR: {e}")
