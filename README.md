# IMDB ETL на Apache Spark (PySpark)

Лабораторна робота №4 з дисципліни «Методи та засоби інженерії даних та знань»:
ETL-конвеєр, що обробляє відкриті набори даних IMDB засобами PySpark і Spark SQL.

## Структура

```
main.py            запуск конвеєра: тестовий DataFrame, огляд даних, завдання 1–8
visualize.py       графіки за результатами завдань
src/config.py      шляхи та SparkSession (local[*])
src/schemas.py     схеми (StructType) файлів IMDB
src/etl_io.py      Extract (read_data) та Load (write_data)
src/tasks.py       Transform: завдання 1–8
imdb-data/         вхідні файли *.tsv.gz (не в репозиторії)
imdb-results/      результати у форматі TSV (не в репозиторії)
figures/           графіки
```

## Завдання

| № | Результат | Файли |
|---|---|---|
| 1 | назви, доступні українською (region = UA) | title.akas |
| 2 | люди, народжені у 1801–1900 роках | name.basics |
| 3 | фільми тривалістю понад 2 години | title.basics, title.akas |
| 4 | актори, назви та зіграні персонажі | title.principals, name.basics, title.akas |
| 5 | топ-100 регіонів за кількістю adult-назв (Spark SQL) | title.basics, title.akas |
| 6 | топ-50 серіалів за кількістю епізодів (віконні функції) | title.episode, title.basics, title.akas |
| 7 | 10 найпопулярніших назв кожного десятиліття | title.basics, title.ratings, title.akas |
| 8 | 10 найпопулярніших назв кожного жанру | title.basics, title.ratings, title.akas |

Популярність визначається кількістю голосів (numVotes), за рівності – середнім рейтингом.

## Запуск

1. Python 3.11+, Java 17 або 21 (змінна `JAVA_HOME`).
2. `pip install -r requirements.txt`
3. Завантажити 7 файлів з https://datasets.imdbws.com/ у `imdb-data/`.
4. `python main.py` (усі завдання) або `python main.py --tasks 6 7 --skip-eda`.
5. `python visualize.py`

На Windows без `winutils.exe` стандартний `df.write.csv` не працює, тому `write_data`
автоматично записує партиції паралельно через `mapInArrow` + pyarrow у тому ж форматі `part-*.tsv`.
