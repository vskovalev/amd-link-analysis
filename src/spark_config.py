from __future__ import annotations

from dataclasses import dataclass

# pyspark runtime config DTO 
@dataclass 
class RuntimeConfig:
    mode: str
    spark_home: str 
    data_path: str 
    graph_cache_dir: str
