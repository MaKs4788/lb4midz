import argparse
import time

import pandas as pd

from src.config import RESULTS_DIR, create_spark
from src.etl_io import write_data
from src.tasks import TASKS, ImdbSources


def test_dataframe(spark):
    df = spark.createDataFrame([("tt0108778", "Friends", "tvSeries", 1994, 236),
                                ("tt0386676", "The Office", "tvSeries", 2005, 188),
                                ("tt0111161", "The Shawshank Redemption", "movie", 1994, None)],
                               "tconst string, title string, titleType string, startYear int, episodes int")
    df.printSchema()
    df.show()


def explore(src):
    for name in ["akas", "basics", "names", "principals", "episode", "ratings"]:
        df = getattr(src, name)
        print(f"\n===== {name}: {df.count():,} рядків, {len(df.columns)} стовпців =====")
        df.printSchema()
        df.show(3, truncate=40)


def run(selected, skip_eda):
    started = time.time()
    spark = create_spark()
    print("Spark", spark.version, "| ядер:", spark.sparkContext.defaultParallelism)
    test_dataframe(spark)
    src = ImdbSources(spark)
    if not skip_eda:
        explore(src)
    summary = []
    for name, build in TASKS:
        if selected and not any(name.startswith(f"task{n}_") for n in selected):
            continue
        print(f"\n######## {name} ########")
        start = time.time()
        result = build(src).persist()
        rows = result.count()
        result.show(10, truncate=False)
        write_data(result.coalesce(1) if rows <= 100_000 else result, name)
        result.unpersist()
        seconds = round(time.time() - start, 1)
        print(f"{name}: {rows:,} рядків за {seconds} с")
        summary.append({"task": name, "rows": rows, "seconds": seconds})
    summary = pd.DataFrame(summary)
    summary_path = RESULTS_DIR / "summary.csv"
    if summary_path.exists():
        previous = pd.read_csv(summary_path)
        summary = pd.concat([previous[~previous["task"].isin(summary["task"])], summary])
    summary = summary.sort_values("task")
    summary.to_csv(summary_path, index=False)
    print("\n", summary.to_string(index=False))
    print(f"\nЗагальний час роботи конвеєра: {(time.time() - started) / 60:.1f} хв")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tasks", type=int, nargs="*", default=[])
    parser.add_argument("--skip-eda", action="store_true")
    args = parser.parse_args()
    run(args.tasks, args.skip_eda)
