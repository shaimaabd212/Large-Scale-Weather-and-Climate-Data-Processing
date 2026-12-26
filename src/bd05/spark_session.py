"""PySpark session factory.

Default: local[n] (CI / solo runs).
Lab multi-node: set BD05_ALLOW_CLUSTER=1 and BD05_SPARK_MASTER=spark://HOST:7077.
"""

from __future__ import annotations

import logging
import os
import shutil
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def resolve_java_home() -> str | None:
    """Prefer 64-bit Temurin/OpenJDK 17+; reject 32-bit JRE on PATH."""
    candidates: list[Path] = []
    env = os.environ.get("JAVA_HOME")
    if env:
        candidates.append(Path(env))
    candidates.extend(
        [
            Path(r"C:\bdcache\jdk"),
            Path(r"C:\bdcache\jdk\jdk-17.0.21+9"),
            Path(r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21+9"),
            Path(r"C:\Program Files\Eclipse Adoptium"),
            Path(r"C:\Program Files\Microsoft\jdk-17"),
            Path(r"C:\Program Files\Java"),
            # Linux / WSL / Codespaces (guide: apt openjdk-17-jdk)
            Path("/usr/lib/jvm/java-17-openjdk-amd64"),
            Path("/usr/lib/jvm/java-17-openjdk-arm64"),
            Path("/usr/lib/jvm/java-21-openjdk-amd64"),
            Path("/usr/local/sdkman/candidates/java/current"),
        ]
    )
    expanded: list[Path] = []
    for c in candidates:
        if c.is_dir():
            if (c / "bin" / "java.exe").exists() or (c / "bin" / "java").exists():
                expanded.append(c)
            else:
                for child in sorted(c.glob("jdk*"), reverse=True):
                    if (child / "bin" / "java.exe").exists() or (child / "bin" / "java").exists():
                        expanded.append(child)
    for home in expanded:
        if " (x86)" in str(home):
            logger.warning("Skipping 32-bit Java at %s", home)
            continue
        return str(home)
    return None


def configure_hadoop_home() -> str | None:
    """Windows Spark writes need winutils via HADOOP_HOME (no-op on Linux)."""
    if os.name != "nt":
        return os.environ.get("HADOOP_HOME")
    candidates = [
        os.environ.get("HADOOP_HOME"),
        r"C:\bdcache\hadoop",
        r"C:\hadoop",
        r"C:\temp\hadoop",
    ]
    for c in candidates:
        if not c:
            continue
        home = Path(c)
        if (home / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(home)
            bin_dir = str(home / "bin")
            path = os.environ.get("PATH", "")
            if bin_dir not in path:
                os.environ["PATH"] = bin_dir + os.pathsep + path
            logger.info("HADOOP_HOME=%s (winutils for local Spark writes)", home)
            return str(home)
    logger.warning(
        "HADOOP_HOME/winutils not found — Spark Parquet writes may fail on Windows"
    )
    return None


def configure_java_env() -> str:
    """Set JAVA_HOME / PATH for Spark; raise if no 64-bit JDK found."""
    home = resolve_java_home()
    if not home:
        raise RuntimeError(
            "No 64-bit JDK found. Install Temurin 17+ and set JAVA_HOME. "
            "PATH java is often a 32-bit JRE which cannot run Spark."
        )
    os.environ["JAVA_HOME"] = home
    bin_dir = str(Path(home) / "bin")
    path = os.environ.get("PATH", "")
    if bin_dir not in path:
        os.environ["PATH"] = bin_dir + os.pathsep + path
    configure_hadoop_home()
    logger.info("JAVA_HOME=%s (64-bit JDK for Spark local mode)", home)
    return home


def _resolve_master(spark_cfg: dict[str, Any]) -> tuple[str, bool]:
    env_master = os.environ.get("BD05_SPARK_MASTER", "").strip()
    master = env_master or str(spark_cfg.get("master", "local[2]"))
    allow = os.environ.get("BD05_ALLOW_CLUSTER", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    if not master.startswith("local") and not allow:
        raise ValueError(
            f"BD05 refused non-local master={master!r}. "
            "For the 3-node lab set BD05_ALLOW_CLUSTER=1 "
            "and BD05_SPARK_MASTER=spark://HOST_A:7077."
        )
    return master, (not master.startswith("local"))


def check_spark_home_matches_pyspark() -> None:
    """Fail fast if SPARK_HOME holds a different Spark than the pip pyspark.

    PySpark launches the JVM from $SPARK_HOME when it is set; a different
    version gives cryptic py4j errors such as "Method getConfs ... does not exist".
    """
    home = os.environ.get("SPARK_HOME")
    if not home:
        return
    import pyspark

    jars = list((Path(home) / "jars").glob("spark-core_*.jar"))
    if not jars:
        return
    jar_ver = jars[0].stem.rsplit("-", 1)[-1]
    if jar_ver != pyspark.__version__:
        raise RuntimeError(
            f"SPARK_HOME={home} is Spark {jar_ver} but pyspark is {pyspark.__version__}. "
            "They must be identical (driver and executors exchange serialized classes). "
            "Install the matching Spark (scripts/cluster/install_spark.sh) or unset SPARK_HOME "
            "for local runs."
        )


def build_spark(cfg: dict[str, Any]):
    """Create SparkSession (local by default; spark:// when lab cluster env is set)."""
    import sys

    check_spark_home_matches_pyspark()
    configure_java_env()
    py = sys.executable
    os.environ["PYSPARK_PYTHON"] = py
    os.environ["PYSPARK_DRIVER_PYTHON"] = py

    from pyspark.sql import SparkSession

    spark_cfg = cfg.get("spark", {})
    master, cluster_lab = _resolve_master(spark_cfg)

    local_dirs = (
        spark_cfg.get("local_dirs")
        or os.environ.get("SPARK_LOCAL_DIRS")
        or r"C:\bdcache\spark_tmp\bd05\scratch"
    )
    # Keep scratch separate from workdir/bronze/silver so Spark temp cleanup
    # cannot corrupt curated Parquet lakes.
    Path(local_dirs).mkdir(parents=True, exist_ok=True)
    os.environ["SPARK_LOCAL_DIRS"] = str(local_dirs)

    app_name = (
        "BD05_Weather_Climate_Cluster"
        if cluster_lab
        else spark_cfg.get("app_name", "BD05_Weather_Climate_Local")
    )
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", spark_cfg.get("driver_memory", "2g"))
        .config("spark.executor.memory", spark_cfg.get("executor_memory", "1g"))
        .config("spark.sql.shuffle.partitions", str(spark_cfg.get("shuffle_partitions", 4)))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true" if cluster_lab else "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.local.dir", str(local_dirs))
        .config("spark.pyspark.python", py)
        .config("spark.pyspark.driver.python", py)
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.driver.maxResultSize", "2g")
    )
    if cluster_lab:
        # Our nodes talk through Tailscale relays (~110-130 ms, occasional blips).
        # Default 120s network / 10s heartbeat dropped both executors after a short
        # outage; be more patient so a blip doesn't kill the run.
        builder = (
            builder.config("spark.network.timeout", "300s")
            .config("spark.executor.heartbeatInterval", "30s")
            .config("spark.task.maxFailures", "8")
            # One HDFS copy per block: replication 2 doubles B<->C traffic through
            # the throttled relay. Fine for a lab lake (raw data is re-downloadable).
            .config("spark.hadoop.dfs.replication", "1")
        )
        driver_host = os.environ.get("BD05_DRIVER_HOST", "").strip()
        if driver_host:
            builder = builder.config("spark.driver.host", driver_host)
            builder = builder.config("spark.driver.bindAddress", "0.0.0.0")
    else:
        builder = (
            builder.config("spark.driver.host", "127.0.0.1").config(
                "spark.driver.bindAddress", "127.0.0.1"
            )
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    mode = "cluster_lab" if cluster_lab else spark_cfg.get("execution_mode", "local")
    logger.info(
        "SparkSession ready: master=%s execution_mode=%s",
        spark.sparkContext.master,
        mode,
    )
    return spark


def stop_spark(spark) -> None:
    try:
        spark.stop()
    except Exception as exc:  # noqa: BLE001
        logger.warning("spark.stop() issue: %s", exc)


def which_java() -> str | None:
    return shutil.which("java")
