from dataclasses import dataclass

from pyspark.sql import DataFrame


@dataclass
class PageRankResult:
    ranks: DataFrame
    history: list[float]
    edges: DataFrame
    vertices: DataFrame
    iterations: int
