import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import os
import time
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from check_last_statistic import SensorStatisticUpdater


# Fungsi pembulatan waktu ke slot 10 menit berikutnya: 01, 11, 21, dst.
def align_to_custom_10min(dt):
    anchor = [1, 11, 21, 31, 41, 51]
    next_min = next((m for m in anchor if m > dt.minute), 1)
    return dt.replace(minute=next_min, second=0, microsecond=0)


# Fungsi mendapatkan timestamp terakhir dari tabel statistik
def get_last_stat_time(engine, stat_table):
    query = f"SELECT MAX(local_datetime) FROM {stat_table};"
    try:
        with engine.begin() as conn:
            result = conn.execute(text(query)).scalar()
            return result
    except Exception as e:
        print(f"⚠️ Gagal ambil waktu terakhir dari {stat_table}: {e}")
        return None


# Fungsi utama proses agregasi per tabel
def process_table(table, fields, engine):
    stat_map = {"MIN": "min", "MAX": "max", "AVG": "average"}
    stats = ",\n  ".join(
        [
            f"{func}({f}) AS {prefix}_{f}"
            for f in fields
            for func, prefix in stat_map.items()
        ]
    )

    stat_table = f"{table}_statistic"
    last_time = get_last_stat_time(engine, stat_table)
    print(f"\U0001f4c1 [{table}] Waktu terakhir di {stat_table}: {last_time}")
    if last_time is None:
        last_time_query = f"SELECT MIN(local_datetime) FROM {table};"
        with engine.begin() as conn:
            last_time = conn.execute(text(last_time_query)).scalar()
            if last_time is None:
                print(
                    f"\U0001f4ed [{table}] Tidak ada data sama sekali di tabel sumber."
                )
                return False

    start_time = align_to_custom_10min(last_time)
    updater = SensorStatisticUpdater(engine)
    slot_processed = False

    while start_time + timedelta(minutes=10) <= datetime.now():
        end_time = start_time + timedelta(minutes=10)
        print("time di loop", start_time, "dan end_time", end_time)

        check_data_query = f"""
        SELECT COUNT(*) FROM {table}
        WHERE local_datetime BETWEEN '{start_time}' AND '{end_time}'
        """
        with engine.begin() as conn:
            data_count = conn.execute(text(check_data_query)).scalar()

        if table == "gps":
            query = f"""
            SELECT 
                TIMESTAMP '{start_time}' AS local_datetime,
                sensor_id,
                sensor_name,
                {stats}
            FROM {table}
            WHERE local_datetime >= '{start_time}' 
                AND local_datetime < '{end_time}'
            GROUP BY sensor_id, sensor_name
            ORDER BY sensor_id;
            """
        else:
            query = f"""
            SELECT 
                TIMESTAMP '{start_time}' AS local_datetime,
                sensor_id,
                sensor_name,
                remote_host_name,
                {stats}
            FROM {table}
            WHERE local_datetime >= '{start_time}' 
                AND local_datetime < '{end_time}'
            GROUP BY sensor_id, sensor_name, remote_host_name
            ORDER BY sensor_id;
            """
        df = pd.read_sql(query, engine)

        if df.empty:
            print(f"\U0001f4ed [{table}] Tidak ada data hasil agregat (df kosong).")
            start_time += timedelta(minutes=10)
            continue

        for col in df.columns:
            if any(prefix in col for prefix in ["min_", "max_", "average_"]):
                df[col] = df[col].round(3)

        if (
            table in ["anemometers_2d", "anemometers_3d", "atrhs", "tilts", "gps"]
            and "ref" not in df.columns
        ):
            df["ref"] = None

        rows_to_insert = []

        for _, row in df.iterrows():
            ts = row["local_datetime"]
            sn = str(row["sensor_name"]).strip()

            if not sn:
                print(f"⚠️ [{table}] sensor_name kosong, baris dilewati.")
                continue

            check_query = f"""
            SELECT COUNT(*) FROM {stat_table}
            WHERE local_datetime = '{ts}'
                AND sensor_name = '{sn}'
            """
            try:
                with engine.begin() as conn:
                    count = conn.execute(text(check_query)).scalar()
                    if count > 0:
                        print(f"⏩ [{table}] Data {sn} @ {ts} sudah ada, skip insert.")
                    else:
                        rows_to_insert.append(row)
            except Exception as e:
                print(f"⚠️ [{table}] Gagal cek/insert {sn}@{ts}: {e}")
                continue

        if rows_to_insert:
            insert_df = pd.DataFrame(rows_to_insert)
            try:
                insert_df.to_sql(stat_table, engine, index=False, if_exists="append")
                print(f"🗃️ [{table}] {len(insert_df)} data baru disimpan ke DB.")
                updater.run(only_update_existing=True)
                slot_processed = True
            except Exception as e:
                print(f"⚠️ [{table}] Gagal insert ke {stat_table}: {e}")
        else:
            print(f"ℹ️ [{table}] Semua data sudah ada atau tidak valid.")

        start_time += timedelta(minutes=10)
        print("next start_time:", start_time)

    if not slot_processed:
        print(f"📭 [{table}] Tidak ada slot yang diproses pada siklus ini.")
    return slot_processed


# Konfigurasi dan koneksi DB
load_dotenv()
db_url = f"postgresql://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
engine = create_engine(db_url)

# Tabel dan kolom sumber
tables = {
    "gps": ["delta_n", "delta_e", "delta_h"],
}

print(
    "🚀 Statistik berjalan otomatis setiap slot 10 menit (01,11,...), setelah slot selesai."
)

try:
    while True:
        with ThreadPoolExecutor(max_workers=len(tables)) as executor:
            futures = [
                executor.submit(process_table, table, fields, engine)
                for table, fields in tables.items()
            ]
        results = [f.result() for f in futures]

        if not any(results):
            print("⌛ Tidak ada data baru. Menunggu 10 detik...\n")
        time.sleep(10)

except KeyboardInterrupt:
    while True:
        confirm = (
            input("\n⚠️ Ctrl+C ditekan. Yakin ingin keluar? (y/n): ").strip().lower()
        )
        if confirm in ["y", "yes"]:
            print("👋 Program dihentikan oleh pengguna.")
            break
        elif confirm in ["n", "no"]:
            print("✅ Melanjutkan kembali...\n")
            break
        else:
            print("❓ Pilihan tidak dikenali. Ketik 'y' atau 'n'.")
