import os
from pathlib import Path

_CLASSPATH_FILE = Path("/opt/hadoop.classpath")


def ensure_hadoop_classpath():
    """Set CLASSPATH so pyarrow can open hdfs:// URIs."""
    if os.environ.get("CLASSPATH"):
        return

    if _CLASSPATH_FILE.is_file():
        os.environ["CLASSPATH"] = _CLASSPATH_FILE.read_text(encoding="utf-8").strip()
