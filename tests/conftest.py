import pytest
from pathlib import Path
import os
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("concordant-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    yield session
    session.stop()

@pytest.fixture(scope="session")
def yaml_filepath_fauxmop_basic():
    return os.path.join(Path(__file__).parent.parent, "examples/fauxmop-basic.yaml")

@pytest.fixture(scope="session")
def yaml_filepath_fauxmop_grouped():
    return os.path.join(Path(__file__).parent.parent, "examples/fauxmop-grouped.yaml")

@pytest.fixture(scope="session")
def yaml_filepath_synthea():
    return os.path.join(Path(__file__).parent.parent, "examples/synthea.yaml")

