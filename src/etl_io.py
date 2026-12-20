import shutil

import pyarrow as pa
import pyarrow.csv as pa_csv
from py4j.protocol import Py4JJavaError
from pyspark import TaskContext

from src.config import DATA_DIR, RESULTS_DIR


def read_data(spark, file_name, schema):
    return spark.read.csv(str(DATA_DIR / file_name),
                          header=True,
                          sep="\t",
                          quote="",
                          nullValue="\\N",
                          schema=schema)


def _arrow_partition_writer(output_dir):
    def write_partition(batches):
        part = TaskContext.get().partitionId()
        path = f"{output_dir}/part-{part:05d}.tsv"
        rows = 0
        writer = None
        with open(path, "wb") as sink:
            for batch in batches:
                if writer is None:
                    writer = pa_csv.CSVWriter(sink, batch.schema,
                                              write_options=pa_csv.WriteOptions(delimiter="\t"))
                writer.write_batch(batch)
                rows += batch.num_rows
            if writer is not None:
                writer.close()
        yield pa.RecordBatch.from_arrays([pa.array([part], pa.int32()), pa.array([rows], pa.int64())],
                                         names=["part", "rows"])
    return write_partition


def write_data(df, task_name):
    output_dir = RESULTS_DIR / task_name
    print(f"Запис результату у: {output_dir}")
    try:
        df.write.csv(str(output_dir), header=True, sep="\t", mode="overwrite")
        return
    except Py4JJavaError as error:
        if "winutils" not in str(error) and "HADOOP_HOME" not in str(error):
            raise
    shutil.rmtree(output_dir, ignore_errors=True)
    output_dir.mkdir(parents=True)
    written = (df.mapInArrow(_arrow_partition_writer(output_dir.as_posix()), "part int, rows long")
               .groupBy().sum("rows").first()[0])
    for empty in output_dir.glob("part-*.tsv"):
        if empty.stat().st_size == 0:
            empty.unlink()
    (output_dir / "_SUCCESS").touch()
    print(f"Записано рядків: {written}, файлів: {len(list(output_dir.glob('part-*.tsv')))}")
