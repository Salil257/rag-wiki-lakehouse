"""Table storage: Parquet folders locally, Delta tables on Databricks."""
import shutil
from pathlib import Path


class LocalStorage:
    def __init__(self, spark, root):
        self.spark, self.root = spark, Path(root).resolve()

    def exists(self, name):
        return (self.root / name).exists()

    def read(self, name):
        return self.spark.read.parquet(str(self.root / name))

    def append(self, df, name):
        df.write.mode("append").parquet(str(self.root / name))

    def overwrite(self, df, name):
        # Write beside the table, then swap, so a failed write keeps the old data.
        new, live = self.root / f"_{name}_new", self.root / name
        df.write.mode("overwrite").parquet(str(new))
        shutil.rmtree(live, ignore_errors=True)
        new.rename(live)


class DeltaStorage:
    def __init__(self, spark, schema):
        self.spark, self.schema = spark, schema

    def exists(self, name):
        return self.spark.catalog.tableExists(f"{self.schema}.{name}")

    def read(self, name):
        return self.spark.table(f"{self.schema}.{name}")

    def append(self, df, name):
        df.write.format("delta").mode("append").saveAsTable(f"{self.schema}.{name}")

    def overwrite(self, df, name):
        (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable(f"{self.schema}.{name}"))
