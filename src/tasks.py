import pyspark.sql.functions as F
import pyspark.sql.types as T
from pyspark import StorageLevel
from pyspark.sql.window import Window

from src.etl_io import read_data
from src.schemas import (schema_akas, schema_basics, schema_episode, schema_names,
                         schema_principals, schema_ratings)


class ImdbSources:
    def __init__(self, spark):
        self.spark = spark
        self._cache = {}

    def _get(self, name, file_name, schema):
        if name not in self._cache:
            self._cache[name] = (read_data(self.spark, file_name, schema)
                                 .repartition(48)
                                 .persist(StorageLevel.MEMORY_AND_DISK))
        return self._cache[name]

    @property
    def akas(self):
        return self._get("akas", "title.akas.tsv.gz", schema_akas)

    @property
    def basics(self):
        return self._get("basics", "title.basics.tsv.gz", schema_basics)

    @property
    def names(self):
        return self._get("names", "name.basics.tsv.gz", schema_names)

    @property
    def principals(self):
        return self._get("principals", "title.principals.tsv.gz", schema_principals)

    @property
    def episode(self):
        return self._get("episode", "title.episode.tsv.gz", schema_episode)

    @property
    def ratings(self):
        return self._get("ratings", "title.ratings.tsv.gz", schema_ratings)

    def original_titles(self):
        return (self.akas
                .filter(F.col("isOriginalTitle") == 1)
                .filter(F.col("title").isNotNull())
                .dropDuplicates(["titleId"])
                .select("titleId", "title"))


def task1_ukrainian_titles(src):
    return (src.akas
            .where(F.col("region") == "UA")
            .select(F.col("titleId"), F.col("title").alias("title_in_Ukrainian")))


def task2_born_19th_century(src):
    return (src.names
            .where(F.col("birthYear").between(1801, 1900))
            .select("primaryName", "birthYear", "deathYear", "primaryProfession")
            .orderBy("birthYear", "primaryName"))


def task3_long_movies(src):
    long_movies = (src.basics
                   .filter((F.col("titleType") == "movie") & (F.col("runtimeMinutes") > 120))
                   .select("tconst", "runtimeMinutes"))
    return (long_movies
            .join(src.original_titles(), long_movies["tconst"] == F.col("titleId"), "inner")
            .select(F.col("title").alias("title_original"),
                    F.col("runtimeMinutes").alias("duration_in_minutes"))
            .orderBy(F.col("duration_in_minutes").desc()))


def task4_actors_characters(src):
    actors = (src.principals
              .filter(F.col("category").isin("actor", "actress"))
              .filter(F.col("characters").isNotNull())
              .withColumn("character", F.explode(F.from_json("characters", T.ArrayType(T.StringType()))))
              .select("tconst", "nconst", "category", "character"))
    return (actors
            .join(src.names.select("nconst", "primaryName"), "nconst", "inner")
            .join(src.original_titles(), actors["tconst"] == F.col("titleId"), "inner")
            .select(F.col("primaryName").alias("person"), F.col("title"), F.col("character"),
                    F.col("category")))


def task5_adult_by_region(src):
    src.basics.createOrReplaceTempView("title_basics")
    src.akas.createOrReplaceTempView("title_akas")
    return src.spark.sql("""
        SELECT a.region, COUNT(DISTINCT a.titleId) AS adult_titles
        FROM title_basics b
        JOIN title_akas a ON a.titleId = b.tconst
        WHERE b.isAdult = 1 AND a.region IS NOT NULL
        GROUP BY a.region
        ORDER BY adult_titles DESC, a.region
        LIMIT 100
    """)


def task6_top_series_by_episodes(src):
    window_series = Window.partitionBy("parentTconst")
    window_rank = Window.partitionBy("parentTconst").orderBy(F.col("seasonNumber").desc_nulls_last(),
                                                            F.col("episodeNumber").desc_nulls_last())
    per_series = (src.episode
                  .withColumn("episodes_count", F.count("tconst").over(window_series))
                  .withColumn("seasons_count", F.size(F.collect_set("seasonNumber").over(window_series)))
                  .withColumn("rank_in_series", F.row_number().over(window_rank))
                  .filter(F.col("rank_in_series") == 1)
                  .select("parentTconst", "episodes_count", "seasons_count"))
    series = src.basics.filter(F.col("titleType").isin("tvSeries", "tvMiniSeries")).select("tconst")
    top = (per_series
           .join(series, per_series["parentTconst"] == series["tconst"], "inner")
           .join(src.original_titles(), per_series["parentTconst"] == F.col("titleId"), "inner")
           .select(F.col("title").alias("series_title"), "episodes_count", "seasons_count"))
    window_top = Window.orderBy(F.col("episodes_count").desc(), F.col("series_title"))
    return (top
            .withColumn("rank", F.row_number().over(window_top))
            .filter(F.col("rank") <= 50)
            .select("rank", "series_title", "episodes_count", "seasons_count"))


def _rated_titles(src):
    return (src.basics
            .filter((F.col("isAdult") == 0) & (F.col("titleType") != "tvEpisode"))
            .join(src.ratings, "tconst", "inner")
            .join(src.original_titles(), F.col("tconst") == F.col("titleId"), "inner")
            .select("tconst", "title", "titleType", "startYear", "genres", "averageRating", "numVotes"))


def task7_top10_by_decade(src):
    movies = (_rated_titles(src)
              .filter(F.col("startYear").isNotNull())
              .withColumn("decade", (F.floor(F.col("startYear") / 10) * 10).cast(T.IntegerType())))
    window_decade = Window.partitionBy("decade").orderBy(F.col("numVotes").desc(),
                                                         F.col("averageRating").desc())
    return (movies
            .withColumn("rank_in_decade", F.row_number().over(window_decade))
            .filter(F.col("rank_in_decade") <= 10)
            .select("decade", "rank_in_decade", "title", "titleType", "startYear", "averageRating", "numVotes")
            .orderBy(F.col("decade").desc(), "rank_in_decade"))


def task8_top10_by_genre(src):
    movies = (_rated_titles(src)
              .filter(F.col("genres").isNotNull())
              .withColumn("genre", F.explode(F.split(F.col("genres"), ",")))
              .filter(F.col("genre") != "Adult"))
    window_genre = Window.partitionBy("genre").orderBy(F.col("numVotes").desc(),
                                                       F.col("averageRating").desc())
    return (movies
            .withColumn("rank_in_genre", F.row_number().over(window_genre))
            .filter(F.col("rank_in_genre") <= 10)
            .select("genre", "rank_in_genre", "title", "titleType", "startYear", "averageRating", "numVotes")
            .orderBy("genre", "rank_in_genre"))


TASKS = [
    ("task1_ukrainian_titles", task1_ukrainian_titles),
    ("task2_born_19th_century", task2_born_19th_century),
    ("task3_long_movies", task3_long_movies),
    ("task4_actors_characters", task4_actors_characters),
    ("task5_adult_by_region", task5_adult_by_region),
    ("task6_top50_series_by_episodes", task6_top_series_by_episodes),
    ("task7_top10_by_decade", task7_top10_by_decade),
    ("task8_top10_by_genre", task8_top10_by_genre),
]
