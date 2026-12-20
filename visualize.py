import matplotlib.pyplot as plt
import pandas as pd

from src.config import FIGURES_DIR, RESULTS_DIR

FIGURES_DIR.mkdir(exist_ok=True)


def load(task_name):
    parts = sorted((RESULTS_DIR / task_name).glob("part-*"))
    return pd.concat([pd.read_csv(p, sep="\t") for p in parts], ignore_index=True)


def save(fig, name):
    fig.tight_layout()
    fig.savefig(FIGURES_DIR / name, dpi=150)
    plt.close(fig)


def short(text, size=38):
    return text if len(text) <= size else text[:size - 1] + "…"


def plot_people_and_movies():
    people = load("task2_born_19th_century")
    movies = load("task3_long_movies")
    fig, ax = plt.subplots(1, 2, figsize=(13, 4.5))
    (people["birthYear"] // 10 * 10).value_counts().sort_index().plot(
        kind="bar", ax=ax[0], color="#4C72B0", edgecolor="black", rot=45)
    ax[0].set_title("Завдання 2: люди, народжені у XIX ст., за десятиліттями")
    ax[0].set_xlabel("Десятиліття народження")
    ax[0].set_ylabel("Кількість людей")
    movies["duration_in_minutes"].clip(upper=300).plot(kind="hist", bins=36, ax=ax[1], color="#55A868",
                                                       edgecolor="black")
    ax[1].set_title("Завдання 3: тривалість фільмів > 120 хв")
    ax[1].set_xlabel("Тривалість, хв (300+ об'єднано)")
    ax[1].set_ylabel("Кількість фільмів")
    for a in ax:
        a.grid(axis="y", alpha=0.3)
    save(fig, "task2_3_distributions.png")


def plot_adult_regions():
    regions = load("task5_adult_by_region").head(20).iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(regions["region"], regions["adult_titles"], color="#C44E52", edgecolor="black")
    ax.set_xscale("log")
    ax.set_title("Завдання 5: топ-20 регіонів за кількістю adult-назв (лог. шкала)")
    ax.set_xlabel("Кількість унікальних назв")
    for y, v in enumerate(regions["adult_titles"]):
        ax.text(v * 1.05, y, f"{v:,}".replace(",", " "), va="center", fontsize=8)
    ax.grid(axis="x", alpha=0.3)
    save(fig, "task5_adult_regions.png")


def plot_series():
    series = load("task6_top50_series_by_episodes").head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.barh([short(t) for t in series["series_title"]], series["episodes_count"], color="#8172B2",
            edgecolor="black")
    ax.set_title("Завдання 6: топ-15 серіалів за кількістю епізодів")
    ax.set_xlabel("Кількість епізодів")
    for y, v in enumerate(series["episodes_count"]):
        ax.text(v, y, f" {v:,}".replace(",", " "), va="center", fontsize=8)
    ax.grid(axis="x", alpha=0.3)
    save(fig, "task6_top_series.png")


def plot_top_by_group(task_name, group, label, title, file_name):
    data = load(task_name)
    top1 = data[data[f"rank_in_{group}"] == 1].sort_values(group, ascending=False)
    fig, ax = plt.subplots(figsize=(11, max(4.5, 0.32 * len(top1))))
    labels = [f"{g}: {short(t, 34)}" for g, t in zip(top1[group], top1["title"])]
    ax.barh(labels, top1["numVotes"] / 1e6, color="#DD8452", edgecolor="black")
    ax.set_title(title)
    ax.set_xlabel("Кількість голосів, млн")
    ax.set_ylabel(label)
    for y, (v, r) in enumerate(zip(top1["numVotes"], top1["averageRating"])):
        votes = f"{v / 1e6:.2f} млн" if v >= 100_000 else f"{v / 1e3:.1f} тис."
        ax.text(v / 1e6, y, f" {votes}, ★{r}", va="center", fontsize=8)
    ax.grid(axis="x", alpha=0.3)
    save(fig, file_name)


def plot_summary():
    summary = pd.read_csv(RESULTS_DIR / "summary.csv")
    fig, ax = plt.subplots(1, 2, figsize=(13, 4.5))
    labels = [t.split("_")[0].replace("task", "Завд. ") for t in summary["task"]]
    ax[0].bar(labels, summary["rows"], color="#4C72B0", edgecolor="black")
    ax[0].set_yscale("log")
    ax[0].set_title("Кількість рядків у результатах (лог. шкала)")
    ax[1].bar(labels, summary["seconds"], color="#937860", edgecolor="black")
    ax[1].set_title("Час виконання завдання, с")
    for a in ax:
        a.tick_params(axis="x", rotation=45)
        a.grid(axis="y", alpha=0.3)
    save(fig, "summary.png")


if __name__ == "__main__":
    plot_people_and_movies()
    plot_adult_regions()
    plot_series()
    plot_top_by_group("task7_top10_by_decade", "decade", "Десятиліття",
                      "Завдання 7: найпопулярніша назва кожного десятиліття", "task7_top_by_decade.png")
    plot_top_by_group("task8_top10_by_genre", "genre", "Жанр",
                      "Завдання 8: найпопулярніша назва кожного жанру", "task8_top_by_genre.png")
    plot_summary()
    print("Графіки збережено у", FIGURES_DIR)
