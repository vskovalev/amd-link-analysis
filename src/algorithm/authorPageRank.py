from dataclasses import dataclass
import shutil
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel
from tqdm.auto import tqdm

from algorithm.pageRankResult import PageRankResult


@dataclass
class AuthorPageRank:
    spark: SparkSession
    damping: float = 0.85
    max_iterations: int = 30
    tolerance: float = 1e-4
    graph_cache_dir: str = "/tmp/arxiv_graph_cache"
    shuffle_partitions: int = 512

    def _clear_graph_cache(self) -> None:
        cache_path = Path(self.graph_cache_dir.removeprefix("file://"))
        if cache_path.exists():
            shutil.rmtree(cache_path)

    @staticmethod
    def author_id(authors_parsed_col: Column) -> Column:
        return F.concat_ws(
            "|",
            authors_parsed_col.getItem(0),
            authors_parsed_col.getItem(1),
        )

    def _materialize_parquet(
        self,
        df: DataFrame,
        path: str,
        *,
        output_partitions: int = 64,
    ) -> DataFrame:
        df.coalesce(output_partitions).write.mode("overwrite").parquet(path)
        return self.spark.read.parquet(path)

    def build_graph(self, papers: DataFrame) -> tuple[DataFrame, DataFrame]:
        papers_with_authors = papers.filter(F.size("authors_parsed") >= 2).select(
            "id",
            "authors_parsed",
        )

        authors_per_paper = papers_with_authors.select(
            "id",
            F.explode("authors_parsed").alias("author"),
        ).select("id", self.author_id(F.col("author")).alias("author_id"))

        authors_per_paper = authors_per_paper.repartition(
            self.shuffle_partitions,
            "id",
        )

        pairs = (
            authors_per_paper.alias("a")
            .join(authors_per_paper.alias("b"), "id")
            .where(F.col("a.author_id") < F.col("b.author_id"))
            .select(
                F.col("a.author_id").alias("src"),
                F.col("b.author_id").alias("dst"),
            )
            .groupBy("src", "dst")
            .count()
            .select("src", "dst")
        )
        pairs = self._materialize_parquet(pairs, f"{self.graph_cache_dir}/pairs")

        forward_path = f"{self.graph_cache_dir}/edges_forward"
        reverse_path = f"{self.graph_cache_dir}/edges_reverse"
        pairs.select("src", "dst").coalesce(64).write.mode("overwrite").parquet(
            forward_path
        )
        pairs.select(F.col("dst").alias("src"), F.col("src").alias("dst")).coalesce(
            64
        ).write.mode("overwrite").parquet(reverse_path)

        edges = self.spark.read.parquet(forward_path).unionByName(
            self.spark.read.parquet(reverse_path)
        )

        vertices = (
            edges.select(F.col("src").alias("author_id"))
            .union(edges.select(F.col("dst").alias("author_id")))
            .groupBy("author_id")
            .count()
            .select("author_id")
        )
        vertices = self._materialize_parquet(
            vertices,
            f"{self.graph_cache_dir}/vertices",
            output_partitions=32,
        )

        return vertices, edges

    def _outdegrees(self, edges: DataFrame) -> DataFrame:
        return edges.groupBy("src").agg(F.count("*").alias("out_degree"))

    def _pagerank_step(
        self,
        *,
        edges: DataFrame,
        vertices: DataFrame,
        ranks: DataFrame,
        out_degrees: DataFrame,
        teleport: float,
        n: int,
    ) -> tuple[DataFrame, float]:
        contributions = (
            edges.join(ranks, edges.src == ranks.author_id)
            .join(out_degrees, edges.src == out_degrees.src)
            .groupBy(F.col("dst").alias("author_id"))
            .agg(F.sum(F.col("rank") / F.col("out_degree")).alias("incoming"))
        )

        dangling_row = (
            ranks.join(out_degrees, ranks.author_id == out_degrees.src, "left")
            .filter(F.col("out_degree").isNull())
            .agg(F.coalesce(F.sum("rank"), F.lit(0.0)).alias("dangling"))
            .first()
        )
        dangling_mass = float(dangling_row["dangling"] or 0.0)

        new_ranks = vertices.join(contributions, "author_id", "left").select(
            "author_id",
            (
                F.lit(teleport)
                + F.lit(self.damping)
                * (F.coalesce(F.col("incoming"), F.lit(0.0)) + F.lit(dangling_mass / n))
            ).alias("rank"),
        )

        delta_row = (
            ranks.alias("old")
            .join(new_ranks.alias("new"), "author_id")
            .agg(F.max(F.abs(F.col("new.rank") - F.col("old.rank"))).alias("delta"))
            .first()
        )
        delta = float(delta_row["delta"] or 0.0)

        return new_ranks, delta

    def _cached_outdegrees(self, edges: DataFrame) -> DataFrame:
        path = f"{self.graph_cache_dir}/out_degrees"
        self._outdegrees(edges).coalesce(32).write.mode("overwrite").parquet(path)
        return self.spark.read.parquet(path)

    def run(self, papers: DataFrame, show_progress: bool = False) -> PageRankResult:
        if show_progress:
            print("Building co-authorship graph (local disk cache)...")
            print("  step 1/3: co-author pairs (self-join + dedup)...")

        self._clear_graph_cache()
        vertices, edges = self.build_graph(papers)
        small_cache = StorageLevel.MEMORY_AND_DISK
        edge_cache = StorageLevel.DISK_ONLY

        n = vertices.count()
        if show_progress:
            print(f"  |V| = {n:,}")

        vertices = vertices.persist(small_cache)
        edges = edges.persist(edge_cache)

        out_degrees = self._cached_outdegrees(edges).persist(small_cache)
        out_degrees.count()

        ranks = vertices.select(
            "author_id",
            (F.lit(1.0) / F.lit(n)).alias("rank"),
        ).persist(small_cache)

        teleport = (1.0 - self.damping) / n
        history: list[float] = []
        iteration = 0

        for iteration in tqdm(
            range(1, self.max_iterations + 1),
            desc="PageRank",
            unit="iter",
            disable=not show_progress,
        ):
            new_ranks, delta = self._pagerank_step(
                edges=edges,
                vertices=vertices,
                ranks=ranks,
                out_degrees=out_degrees,
                teleport=teleport,
                n=n,
            )
            ranks.unpersist()
            ranks = new_ranks.persist(small_cache)
            history.append(delta)
            if show_progress:
                tqdm.write(f"  iter {iteration}: delta={delta:.2e}")

            if delta < self.tolerance:
                break

        final_ranks = ranks.withColumn("iteration", F.lit(iteration))
        return PageRankResult(
            ranks=final_ranks,
            history=history,
            edges=edges,
            vertices=vertices,
            iterations=iteration,
        )
