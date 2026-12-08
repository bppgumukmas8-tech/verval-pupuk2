import os
import io
import pandas as pd
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload
from google.oauth2 import service_account
from datetime import datetime
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import json
from collections import defaultdict

# ----------------------------------------------------
# KONFIGURASI (TETAP)
# ----------------------------------------------------

FOLDER_ID = "1AXQdEUW1dXRcdT0m0QkzvT7ZJjN0Vt4E"
ARCHIVE_FOLDER_ID = "1ZawIfza3gLheAfl2D5ocliV0LWpzFFD_"

SENDER_EMAIL = os.environ.get("SENDER_EMAIL")
SENDER_PASSWORD = os.environ.get("SENDER_EMAIL_PASSWORD")
RECIPIENT_EMAILS = os.environ.get("RECIPIENT_EMAILS", "")
SERVICE_ACCOUNT_JSON = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS_JSON")

RECIPIENT_LIST = [e.strip() for e in RECIPIENT_EMAILS.split(",") if e.strip()]

# ============================
# FUNGSI PEMBACA KONFIGURASI DINAMIS (REVISI TANPA GSPREAD)
# ============================
def ambil_konfigurasi_dinamis():
    MASTER_CONFIG_ID = "1cEUp0-I5LAR3-FPt9xSsIO-fjwJQ-LMMeukqBh-FZWw"
    add_log("🔍 Membaca konfigurasi dari Master Config (via Drive API)...")
    
    try:
        # 1. Ekspor Google Sheets ke format Excel (xlsx) dan simpan di memory
        request = drive.files().export_media(
            fileId=MASTER_CONFIG_ID,
            mimeType='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )
        fh = io.BytesIO()
        downloader = MediaIoBaseDownload(fh, request)
        done = False
        while not done:
            _, done = downloader.next_chunk()
        fh.seek(0)
        
        # 2. Baca semua sheet yang ada di file Excel tersebut
        xls = pd.ExcelFile(fh)
        
        # 3. Cek apakah sheet 'pupuk' ada
        if 'pupuk' not in xls.sheet_names:
            raise ValueError("❌ Sheet 'pupuk' tidak ditemukan di Master Config.")
            
        # 4. Baca sheet 'pupuk' untuk melihat tahun di Cell B1 (baris 0, kolom 1)
        df_pupuk = pd.read_excel(xls, sheet_name='pupuk', header=None)
        tahun_aktif = str(df_pupuk.iloc[0, 1]).strip()
        
        if not tahun_aktif or tahun_aktif.lower() == 'nan':
            raise ValueError("❌ Cell B1 di sheet 'pupuk' kosong. Harap isi tahun.")
            
        add_log(f"📅 Tahun aktif ditemukan: {tahun_aktif}")
        
        # 5. Cek apakah sheet tahun aktif ada
        if tahun_aktif not in xls.sheet_names:
            raise ValueError(f"❌ Sheet '{tahun_aktif}' tidak ditemukan di Master Config.")
            
        # 6. Baca sheet tahun aktif untuk mengambil nilai B40 dan B41
        df_tahun = pd.read_excel(xls, sheet_name=tahun_aktif, header=None)
        
        # B40 = baris index 39, kolom index 1
        # B41 = baris index 40, kolom index 1
        try:
            folder_id = str(df_tahun.iloc[39, 1]).strip()
            archive_folder_id = str(df_tahun.iloc[40, 1]).strip()
        except IndexError:
            raise ValueError(f"❌ Baris B40 atau B41 tidak ditemukan di sheet '{tahun_aktif}'.")
        
        if not folder_id or folder_id.lower() == 'nan' or not archive_folder_id or archive_folder_id.lower() == 'nan':
            raise ValueError(f"❌ ID di cell B40 atau B41 pada sheet '{tahun_aktif}' kosong.")
            
        add_log(f"📁 FOLDER_ID: {folder_id}")
        add_log(f"📁 ARCHIVE_FOLDER_ID: {archive_folder_id}")
        
        return folder_id, archive_folder_id
        
    except Exception as e:
        raise ValueError(f"❌ Gagal membaca konfigurasi dinamis: {e}")

# ----------------------------------------------------
# LOGGING (TETAP)
# ----------------------------------------------------

log_messages = []
processed_files = []
error_messages = []

def add_log(message, is_error=False):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    log_entry = f"[{timestamp}] {message}"
    log_messages.append(log_entry)
    if is_error:
        error_messages.append(log_entry)
    print(log_entry)

# ----------------------------------------------------
# AUTENTIKASI GOOGLE DRIVE (TETAP)
# ----------------------------------------------------

def initialize_drive():
    SCOPES = ["https://www.googleapis.com/auth/drive"]
    if SERVICE_ACCOUNT_JSON:
        creds = service_account.Credentials.from_service_account_info(
            json.loads(SERVICE_ACCOUNT_JSON), scopes=SCOPES
        )
    else:
        creds = service_account.Credentials.from_service_account_file(
            "service_account.json", scopes=SCOPES
        )
    return build("drive", "v3", credentials=creds)

drive = initialize_drive()

# ===== TAMBAHKAN INI DI SINI (BARU) =====
def check_service_account_quota():
    """Cek kuota Service Account"""
    try:
        about = drive.about().get(fields="storageQuota, user").execute()
        quota = about.get("storageQuota", {})
        user = about.get("user", {})
        
        limit = int(quota.get("limit", 0))
        usage = int(quota.get("usage", 0))
        usage_drive = int(quota.get("usageInDrive", 0))
        usage_trash = int(quota.get("usageInTrash", 0))
        
        limit_gb = limit / (1024 ** 3)
        usage_gb = usage / (1024 ** 3)
        free_gb = limit_gb - usage_gb
        trash_gb = usage_trash / (1024 ** 3)
        
        add_log("📊 **KUOTA SERVICE ACCOUNT**")
        add_log(f"  - Email: {user.get('emailAddress', 'N/A')}")
        add_log(f"  - Total: {limit_gb:.2f} GB")
        add_log(f"  - Terpakai: {usage_gb:.2f} GB")
        add_log(f"  - Sisa: {free_gb:.2f} GB")
        add_log(f"  - Sampah: {trash_gb:.2f} GB")
        add_log(f"  - Persentase: {(usage/limit)*100:.1f}%" if limit > 0 else "  - Persentase: N/A")
        
        return free_gb
    except Exception as e:
        add_log(f"❌ Gagal cek kuota: {e}", is_error=True)
        return None

def list_large_files():
    """Lihat file-file besar yang memakan kuota"""
    try:
        files = drive.files().list(
            q="trashed=false",
            fields="files(id, name, size, mimeType)",
            orderBy="size desc",
            pageSize=20
        ).execute().get("files", [])
        
        add_log("📊 **20 FILE TERBESAR**")
        total_size = 0
        for i, f in enumerate(files, 1):
            size_mb = int(f.get("size", 0)) / (1024 * 1024)
            total_size += size_mb
            add_log(f"  {i}. {f['name']} - {size_mb:.2f} MB")
        
        add_log(f"  Total 20 file teratas: {total_size/1024:.2f} GB")
        return files
    except Exception as e:
        add_log(f"❌ Gagal list file besar: {e}", is_error=True)
        return None

def clean_old_archives():
    """Hapus file arsip yang lebih dari 30 hari"""
    from datetime import datetime, timedelta
    
    thirty_days_ago = (datetime.now() - timedelta(days=30)).isoformat() + 'Z'
    
    try:
        files = drive.files().list(
            q=f"'{ARCHIVE_FOLDER_ID}' in parents and modifiedTime < '{thirty_days_ago}'",
            fields="files(id, name, modifiedTime)"
        ).execute().get("files", [])
        
        if files:
            add_log(f"🗑 Menemukan {len(files)} file arsip > 30 hari")
            for f in files:
                try:
                    drive.files().delete(fileId=f["id"]).execute()
                    add_log(f"  - Hapus: {f['name']}")
                except:
                    pass
            
            # Kosongkan trash
            drive.files().emptyTrash().execute()
            add_log("🗑 Trash dikosongkan")
        else:
            add_log("ℹ Tidak ada file arsip > 30 hari")
            
    except Exception as e:
        add_log(f"❌ Gagal membersihkan arsip: {e}", is_error=True)
# ===== SAMPAI SINI =====

# ----------------------------------------------------
# DRIVE UTIL (TETAP)
# ----------------------------------------------------

def download_drive_file(file_id):
    request = drive.files().get_media(fileId=file_id)
    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request)
    done = False
    while not done:
        status, done = downloader.next_chunk()
    fh.seek(0)
    return fh

def move_file_to_folder(file_id, target_folder_id):
    parents = drive.files().get(fileId=file_id, fields="parents").execute().get("parents", [])
    drive.files().update(
        fileId=file_id,
        addParents=target_folder_id,
        removeParents=",".join(parents),
        fields="id, parents"
    ).execute()

def list_files_in_folder(folder_id):
    result = drive.files().list(
        q=f"'{folder_id}' in parents and mimeType='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'",
        fields="files(id, name)"
    ).execute()
    return result.get("files", [])

# ----------------------------------------------------
# FUNGSI BANTUAN UNTUK PARSING TANGGAL
# ----------------------------------------------------

def parse_date_safe(date_str):
    """Parse tanggal dengan format yang lebih fleksibel"""
    if pd.isna(date_str):
        return None
    
    # Coba berbagai format
    date_formats = [
        '%d-%m-%Y',  # 3-1-2026
        '%d/%m/%Y',  # 3/1/2026
        '%Y-%m-%d',  # 2026-01-03
        '%Y/%m/%d',  # 2026/01/03
        '%d %b %Y',  # 3 Jan 2026
        '%d %B %Y',  # 3 Januari 2026
    ]
    
    for fmt in date_formats:
        try:
            return datetime.strptime(str(date_str).strip(), fmt)
        except ValueError:
            continue
    
    # Jika tidak ada yang cocok, coba parsing dengan pandas
    try:
        return pd.to_datetime(date_str, errors='coerce')
    except:
        return None

def extract_month_from_date(date_value):
    """Ekstrak bulan dari tanggal dengan handling error"""
    if pd.isna(date_value):
        return None
    
    bulan_map = {
        1: "Januari", 2: "Februari", 3: "Maret",
        4: "April", 5: "Mei", 6: "Juni",
        7: "Juli", 8: "Agustus", 9: "September",
        10: "Oktober", 11: "November", 12: "Desember"
    }
    
    try:
        if isinstance(date_value, datetime):
            month_num = date_value.month
        else:
            # Jika bukan datetime, coba konversi
            parsed = parse_date_safe(str(date_value))
            if parsed:
                month_num = parsed.month
            else:
                return None
        
        return bulan_map.get(month_num, None)
    except:
        return None

# ----------------------------------------------------
# PROSES EXCEL → RETURN DATAFRAME & BULAN (MODIFIKASI)
# ----------------------------------------------------

def process_excel(file_id, file_name):
    add_log(f"▶ Membaca: {file_name}")

    df = pd.read_excel(download_drive_file(file_id), header=None, dtype=str)

    if len(df) <= 2:
        add_log("⚠ File terlalu pendek", is_error=True)
        return None

    df = df.iloc[1:-1].reset_index(drop=True)
    df.columns = df.iloc[0]
    df = df[1:].reset_index(drop=True)

    # Cari kolom TGL INPUT dan TGL TEBUS
    tgl_input_col = None
    tgl_tebus_col = None
    
    for col in df.columns:
        col_clean = str(col).replace(" ", "").upper()
        if col_clean == "TGLINPUT":
            tgl_input_col = col
        elif col_clean == "TGLTEBUS":
            tgl_tebus_col = col

    if not tgl_input_col:
        add_log("⚠ Kolom TGL INPUT tidak ditemukan", is_error=True)
        return None
    
    if not tgl_tebus_col:
        add_log("⚠ Kolom TGL TEBUS tidak ditemukan", is_error=True)
        return None

    # Rename kolom untuk konsistensi
    df.rename(columns={tgl_input_col: "TGL INPUT", tgl_tebus_col: "TGL TEBUS"}, inplace=True)
    
    # Konversi tanggal dengan cara yang lebih aman
    df["TGL INPUT"] = df["TGL INPUT"].apply(parse_date_safe)
    df["TGL TEBUS"] = df["TGL TEBUS"].apply(parse_date_safe)

    # Cari bulan untuk TGL TEBUS
    bulan_tebus_list = []
    for date_val in df["TGL TEBUS"]:
        bulan = extract_month_from_date(date_val)
        if bulan:
            bulan_tebus_list.append(bulan)
    
    if not bulan_tebus_list:
        add_log("⚠ Tidak ada bulan yang valid di TGL TEBUS", is_error=True)
        return None
    
    # Tentukan bulan berdasarkan modus (yang paling sering muncul)
    from collections import Counter
    bulan_counter = Counter(bulan_tebus_list)
    bulan_tebus = bulan_counter.most_common(1)[0][0]
    add_log(f"  - Bulan TGL TEBUS: {bulan_tebus} (ditemukan {bulan_counter[bulan_tebus]} kali)")
    
    # Cari tanggal terbaru untuk TGL INPUT (untuk catatan update)
    latest_input = df["TGL INPUT"].max()
    
    if pd.isna(latest_input):
        add_log("⚠ TGL INPUT tidak valid", is_error=True)
        return None

    # Bulan dari TGL INPUT (untuk logging saja)
    bulan_input = extract_month_from_date(latest_input)

    return {
        "bulan_input": bulan_input,  # Hanya untuk logging
        "bulan_tebus": bulan_tebus,  # Untuk nama file (berdasarkan modus TGL TEBUS)
        "latest_input": latest_input,  # Tanggal update terakhir
        "df": df,
        "source_file_id": file_id,
        "source_name": file_name,
        "month_counts": dict(bulan_counter)  # Untuk debugging
    }

# ----------------------------------------------------
# MAIN
# ----------------------------------------------------

def main():
         # --- TAMBAHAN BARU: Ambil konfigurasi dinamis ---
    global FOLDER_ID, ARCHIVE_FOLDER_ID
    FOLDER_ID, ARCHIVE_FOLDER_ID = ambil_konfigurasi_dinamis()
    # -----------------------------------------------
    
    # ===== TAMBAHKAN INI DI SINI =====
    add_log("🔍 MENGECEK KUOTA SERVICE ACCOUNT...")
    free_space = check_service_account_quota()
    
    if free_space is not None:
        if free_space < 0.5:  # < 500 MB
            add_log("⚠️ PERINGATAN: Kuota tersisa < 500 MB!", is_error=True)
            add_log("💡 Saran: Jalankan fungsi cleanup atau hapus file manual")
            
            # Tampilkan file besar
            list_large_files()
            
            # Tawarkan cleanup
            add_log("🔄 Menjalankan cleanup otomatis...")
            clean_old_archives()
            
            # Cek ulang setelah cleanup
            add_log("🔍 Cek ulang kuota setelah cleanup...")
            free_space = check_service_account_quota()
        elif free_space < 2:  # < 2 GB
            add_log("⚠️ Kuota tersisa < 2 GB, pertimbangkan cleanup")
            list_large_files()
        else:
            add_log(f"✅ Kuota mencukupi ({free_space:.2f} GB tersisa)")
    # ===== SAMPAI SINI =====
    files = list_files_in_folder(FOLDER_ID)
    if not files:
        add_log("Tidak ada file Excel.")
        return

    monthly_data = defaultdict(list)  # Group berdasarkan bulan TGL TEBUS
    monthly_sources = defaultdict(list)

    # 1️⃣ BACA SEMUA FILE
    for f in files:
        result = process_excel(f["id"], f["name"])
        if result:
            # Group berdasarkan bulan TGL TEBUS
            monthly_data[result["bulan_tebus"]].append(result["df"])
            monthly_sources[result["bulan_tebus"]].append(result)
            add_log(f"  - File '{f['name']}' dikelompokkan ke bulan {result['bulan_tebus']}")

    # 2️⃣ GABUNG PER BULAN (berdasarkan TGL TEBUS)
    for bulan_tebus, df_list in monthly_data.items():
        add_log(f"📊 Menggabungkan {len(df_list)} file untuk bulan {bulan_tebus}")

        # Gabungkan semua dataframe untuk bulan ini
        final_df = pd.concat(df_list, ignore_index=True)
        
        # Cari tanggal update terbaru dari TGL INPUT
        latest_input_date = final_df["TGL INPUT"].max()
        
        if pd.isna(latest_input_date):
            add_log("⚠ Tidak ada tanggal valid di TGL INPUT untuk file gabungan", is_error=True)
            continue
        
        # Tambahkan catatan update dengan tanggal dari TGL INPUT
        note_col = f"Update data input realisasi terakhir {latest_input_date.strftime('%d-%m-%Y %H:%M')}"
        final_df[note_col] = ""

        output = io.BytesIO()
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            final_df.to_excel(writer, index=False, sheet_name="Worksheet")
        output.seek(0)

        # Nama file berdasarkan bulan TGL TEBUS
        filename = f"{bulan_tebus}.xlsx"

        existing = drive.files().list(
            q=f"'{FOLDER_ID}' in parents and name='{filename}'",
            fields="files(id)"
        ).execute().get("files", [])

        media = MediaIoBaseUpload(
            output,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )

        if existing:
            drive.files().update(fileId=existing[0]["id"], media_body=media).execute()
            add_log(f"  - File {filename} diperbarui")
        else:
            drive.files().create(
                body={"name": filename, "parents": [FOLDER_ID]},
                media_body=media
            ).execute()
            add_log(f"  - File {filename} dibuat baru")

        # 3️⃣ ARSIPKAN SEMUA FILE SUMBER
        for src in monthly_sources[bulan_tebus]:
            move_file_to_folder(src["source_file_id"], ARCHIVE_FOLDER_ID)
            processed_files.append({
                "original_name": src["source_name"],
                "new_name": filename,
                "bulan_tebus": bulan_tebus,
                "bulan_input": src["bulan_input"]
            })

        add_log(f"✔ {filename} selesai & {len(monthly_sources[bulan_tebus])} file sumber diarsipkan")
        add_log(f"  - Tanggal update terakhir: {latest_input_date.strftime('%d-%m-%Y %H:%M')}")

    # Ringkasan
    add_log(f"\n📋 RINGKASAN:")
    add_log(f"  - Total file diproses: {len(files)}")
    add_log(f"  - File berhasil digabung: {len(monthly_data)} bulan")
    for bulan in monthly_data:
        add_log(f"    • {bulan}: {len(monthly_data[bulan])} file")

# ----------------------------------------------------

if __name__ == "__main__":
    main()
