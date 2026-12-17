cat << 'EOF' > extract_all.py
import shutil
import sqlite3
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE_OUT = Path.home() / "Desktop/ExtractedPhotos"

MEDIA_EXTS = {
    ".jpg", ".jpeg", ".png", ".heic", ".heif",
    ".gif", ".webp", ".tiff", ".tif", ".raw", ".dng",
    ".mov", ".mp4", ".m4v"
}

backup_dirs = sorted(
    p for p in HERE.iterdir()
    if p.is_dir() and (p / "Manifest.db").exists()
)

if not backup_dirs:
    print("No unencrypted backup folders with Manifest.db found here.")
    raise SystemExit(1)

for backup_dir in backup_dirs:
    out_dir = BASE_OUT / backup_dir.name
    out_dir.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(backup_dir / "Manifest.db")
    cursor = conn.cursor()
    cursor.execute("SELECT fileID, relativePath FROM Files WHERE domain = 'CameraRollDomain'")

    exported = 0
    for file_id, rel_path in cursor.fetchall():
        if not rel_path or Path(rel_path).suffix.lower() not in MEDIA_EXTS:
            continue

        src = backup_dir / file_id[:2] / file_id
        if not src.exists():
            continue

        dst = out_dir / Path(rel_path).name
        if dst.exists():
            stem, suffix = dst.stem, dst.suffix
            idx = 1
            while dst.exists():
                dst = out_dir / f"{stem}_{idx}{suffix}"
                idx += 1

        shutil.copy2(src, dst)
        exported += 1

    conn.close()
    print(f"{backup_dir.name}: exported {exported} files -> {out_dir}")
EOF
