"""Regenerate sample_allmydox.db from the texts in sample_docs/.

The sample database is committed so that the tests need neither allmydox
nor spaCy.  Rebuild it only when allmydox changes its schema or analysis:

    python tests/fixtures/make_sample_db.py /path/to/allmydox [--model de_core_news_sm]

Then rerun the tests: the expected values in the tests may need an update.

Stored folder paths are rewritten to the fixed Windows share
SAMPLE_FOLDER and mtimes to 0, so the file does not depend on where or when
it was built.
"""
import argparse
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
DOCS = HERE / "sample_docs"
TARGET = HERE / "sample_allmydox.db"
SAMPLE_FOLDER = r"\\fileserver\projekte\sample_docs"


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("allmydox", help="Path to an allmydox checkout")
    ap.add_argument("--model", default="de_core_news_sm")
    args = ap.parse_args()

    if TARGET.exists():
        TARGET.unlink()
    subprocess.run(
        [sys.executable, str(Path(args.allmydox) / "main.py"), "--db", str(TARGET),
         "process", str(DOCS), "--ext", "txt", "--model", args.model],
        check=True,
    )
    conn = sqlite3.connect(TARGET)
    conn.execute("UPDATE documents SET folderpath = ?, mtime = 0", (SAMPLE_FOLDER,))
    conn.commit()
    conn.execute("PRAGMA journal_mode = DELETE")
    conn.execute("VACUUM")
    conn.close()
    for suffix in ("-wal", "-shm"):
        p = Path(str(TARGET) + suffix)
        if p.exists():
            os.remove(p)
    print(f"Wrote {TARGET}")


if __name__ == "__main__":
    main()
