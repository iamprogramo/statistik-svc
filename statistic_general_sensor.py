import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import ProgrammingError
from dotenv import load_dotenv
import os
import time
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor
from check_last_statistic import SensorStatisticUpdater
from config import sensor_columns

ANCHORS = [1, 11, 21, 31, 41, 51]
load_dotenv()


# floor ke slot 10-menit khusus (01,11,21,31,41,51)
def floor_to_custom_10min(dt: datetime) -> datetime:
    m = max([a for a in ANCHORS if a <= dt.minute], default=51)
    if m == 51 and dt.minute < 1:
        dt = dt - timedelta(hours=1)
    return dt.replace(minute=m, second=0, microsecond=0)


# next slot 10-menit khusus
def next_custom_10min(dt: datetime) -> datetime:
    m = next((a for a in ANCHORS if a > dt.minute), None)
    if m is None:
        dt = dt + timedelta(hours=1)
        return dt.replace(minute=1, second=0, microsecond=0)
    return dt.replace(minute=m, second=0, microsecond=0)


def get_last_stat_time(engine, stat_table):
    query = f"SELECT MAX(local_datetime) FROM {stat_table};"
    try:
        with engine.begin() as conn:
            result = conn.execute(text(query)).scalar()
            return result
    except ProgrammingError as pe:
        if "does not exist" in str(pe):
            print(f"🛑 Tabel statistik `{stat_table}` belum tersedia.")
        else:
            print(f"⚠️ SQL Error saat akses {stat_table}: {pe}")
    except Exception as e:
        print(f"⚠️ Gagal ambil waktu terakhir dari {stat_table}: {e}")
    return None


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

    # waktu terakhir di statistik
    last_stat_time = get_last_stat_time(engine, stat_table)

    # waktu MIN & MAX di sumber
    with engine.begin() as conn:
        first_data_time = conn.execute(
            text(f"SELECT MIN(local_datetime) FROM {table}")
        ).scalar()
        latest_data_time = conn.execute(
            text(f"SELECT MAX(local_datetime) FROM {table}")
        ).scalar()

    print(
        f"📅 [{table}] Terakhir statistik: {last_stat_time}, Awal di DB: {first_data_time}, Terbaru di DB: {latest_data_time}"
    )

    if not latest_data_time:
        print(f"📭 [{table}] Tidak ada data sama sekali.")
        return False

    # Batas atas: slot lengkap terakhir berdasar data terbaru
    end_slot = floor_to_custom_10min(latest_data_time)

    # Tentukan start slot
    if last_stat_time is None:
        # Backfill: dari awal data (opsi: hanya slot lengkap → loncat ke anchor berikutnya jika awal jatuh di tengah slot)
        start_time = floor_to_custom_10min(first_data_time)
        if (
            first_data_time > start_time
        ):  # awal jatuh di tengah slot → pakai slot berikutnya agar 'slot lengkap only'
            start_time = next_custom_10min(start_time)
    else:
        # Lanjut dari slot setelah last_stat_time
        start_time = next_custom_10min(last_stat_time)

    updater = SensorStatisticUpdater(engine)
    slot_processed = False
    max_slot = 200
    slot_count = 0

    while start_time <= end_slot:
        end_time = start_time + timedelta(minutes=10)
        print(f"⏳ Slot {start_time} s/d {end_time} [{table}]")
        SEIS_SENSOR_NAME = os.getenv("SEIS_SENSOR_NAME")
        SEIS_SENSOR_ID = os.getenv("SEIS_SENSOR_ID")
        # --- Query agregasi per tabel ---
        if table == "seismometers":
            query = f"""
                SELECT 
                    %(start_time)s AS local_datetime,
                    %(seis_id)s    AS sensor_id,
                    %(seis_name)s  AS sensor_name,
                    file_name,
                    {stats}
                FROM {table}
                WHERE local_datetime >= %(start_time)s
                AND local_datetime <  %(end_time)s
                GROUP BY file_name, sensor_id, sensor_name
                ORDER BY local_datetime;
            """
        else:
            query = f"""
                SELECT 
                    %(start_time)s AS local_datetime,
                    sensor_id,
                    sensor_name,
                    {stats}
                FROM {table}
                WHERE local_datetime >= %(start_time)s
                AND local_datetime <  %(end_time)s
                GROUP BY sensor_id, sensor_name
                ORDER BY sensor_id;
            """

        df = pd.read_sql(
            query,
            engine,
            params={
                "start_time": start_time,
                "end_time": end_time,
                "seis_name": SEIS_SENSOR_NAME,
                "seis_id": SEIS_SENSOR_ID,
            },
        )

        if df.empty:
            start_time += timedelta(minutes=10)
            slot_count += 1
            continue

        # round kolom agregat
        if table != "seismometers":
            for col in df.columns:
                if any(prefix in col for prefix in ["min_", "max_", "average_"]):
                    df[col] = df[col].round(3)
        else:
            for col in df.columns:
                if any(prefix in col for prefix in ["min_", "max_", "average_"]):
                    df[col] = df[col]
        # tambah ref jika perlu
        if (
            table
            in [
                "anemometers_2d",
                "anemometers_3d",
                "atrhs",
                "tilts",
                "gps",
                "seismometers",
            ]
            and "ref" not in df.columns
        ):
            df["ref"] = None

        # Cek eksistensi & siapkan insert
        rows_to_insert = []
        check_sql = text(
            f"""
            SELECT 1 FROM {stat_table}
            WHERE local_datetime = :ts AND sensor_name = :sn
            LIMIT 1
        """
        )

        with engine.begin() as conn:
            for _, row in df.iterrows():
                ts = row["local_datetime"]
                sn = (row["sensor_name"] or "").strip()
                if not sn:
                    continue
                exists = conn.execute(check_sql, {"ts": ts, "sn": sn}).scalar()
                if not exists:
                    rows_to_insert.append(row)

        if rows_to_insert:
            insert_df = pd.DataFrame(rows_to_insert)
            try:
                insert_df.to_sql(stat_table, engine, index=False, if_exists="append")
                print(
                    f"🗃️ [{table}] {len(insert_df)} data baru disimpan ke DB (slot {start_time})."
                )
                updater.run(only_update_existing=True)
                slot_processed = True
            except Exception as e:
                print(f"⚠️ [{table}] Gagal insert ke {stat_table}: {e}")

        start_time += timedelta(minutes=10)
        slot_count += 1
        if slot_count >= max_slot:
            print(f"🛑 Stop setelah {max_slot} slot (batas aman).")
            break

    if not slot_processed:
        print(f"📭 [{table}] Tidak ada slot yang diproses pada siklus ini.")
    return slot_processed


# koneksi DB

db_url = f"postgresql://{os.getenv('DB_USER')}:{os.getenv('DB_PASSWORD')}@{os.getenv('DB_HOST')}:{os.getenv('DB_PORT')}/{os.getenv('DB_NAME')}"
engine = create_engine(db_url)

# tabel & kolom sumber
tables = sensor_columns

print(
    "🚀 Statistik berjalan otomatis per slot 10 menit (01,11,21,31,41,51) setelah slot lengkap."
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
            print("⌛ Tidak ada data baru. Menunggu 10 detik...\n", flush=True)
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
