import pytest
import concordant.standardizer as std
from pyspark.sql.types import NumericType, DoubleType, StringType
import pyspark.sql.functions as F

def test_parse_yaml_fauxmop_basic(yaml_filepath_fauxmop_basic):
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    assert "paths" in yaml_data
    assert "id" in yaml_data
    assert "values" in yaml_data
    assert (yaml_data["paths"]["measurement"] == "../data/custom/Faux-MOP.csv")
    assert (yaml_data["paths"]["id_to_unit"] == "../data/custom/id_to_unit.csv")
    assert (yaml_data["id"] == "concept_id")
    assert (yaml_data["values"]["numeric_value"] == 'F.col("value").try_cast("double")')
    assert (yaml_data["values"]["text_value"] == 'F.when(F.col("value").try_cast("double").isNull(), F.col("value"))')
    assert (yaml_data["values"]["unit"] == 'F.col("unit")')

def test_check_yaml_data_fauxmop_basic(yaml_filepath_fauxmop_basic):

    # empty fails
    with pytest.raises(Exception):
        std.check_yaml({})
    
    # fauxmop basic file passes
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    std.check_yaml(yaml_data)

    # pop values and it fails
    yaml_data.pop("values")
    with pytest.raises(Exception):
        std.check_yaml(yaml_data)
    
    # read fresh then pop id and it fails
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    yaml_data.pop("id")
    with pytest.raises(Exception):
        std.check_yaml(yaml_data)
    
    # read fresh then pop paths then fails
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    yaml_data.pop("paths")
    with pytest.raises(Exception):
        std.check_yaml(yaml_data)
    
def test_read_measurements_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    assert "concept_id" in msmt.columns
    assert "value" in msmt.columns
    assert "unit" in msmt.columns

def test_make_joins_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_basic, yaml_data)
    assert set(msmt.columns) == {"concept_id", "value", "unit"}

def test_extract_values_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):

    # extract values
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)

    # tests
    assert "numeric_value" in msmt.columns
    assert "text_value" in msmt.columns
    assert "unit" in msmt.columns
    assert isinstance(msmt.schema["numeric_value"].dataType, NumericType)
    assert isinstance(msmt.schema["numeric_value"].dataType, DoubleType)
    assert isinstance(msmt.schema["unit"].dataType, StringType)
    assert isinstance(msmt.schema["text_value"].dataType, StringType)

def test_apply_groupings_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):

    # apply groupings
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)

    # apply tests
    assert "concept_id_std" in msmt.columns
    assert msmt.filter(F.col("concept_id_std").isNull()).count() == 0

def test_apply_groupings_fauxmop_grouped(spark, yaml_filepath_fauxmop_grouped):

    # apply groupings
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_grouped)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_grouped, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_grouped, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)

    # apply tests
    assert "concept_id_std" in msmt.columns
    assert msmt.filter(F.col("concept_id_std").isNull()).count() == 0
    assert msmt.filter(F.col("concept_id_std") == 1).count() == 0

def test_harmonize_values_units_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):

    # harmonize
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)
    msmt = std.harmonize_values_units(spark, msmt, yaml_data)

    # basic tests
    assert "numeric_value_std" in msmt.columns
    assert "unit_std" in msmt.columns
    assert "concept_id_std" in msmt.columns

    # test unit present IFF numeric value is
    assert msmt.filter(F.col("numeric_value_std").isNotNull() & F.col("unit_std").isNull()).count() == 0
    assert msmt.filter(F.col("unit_std").isNotNull() & F.col("numeric_value_std").isNull()).count() == 0

    # test non-null unit is homogenous in concept_id_st
    has_unit = msmt.filter(F.col("unit_std").isNotNull())
    num_units_by_id = has_unit.groupBy("concept_id_std").agg(F.countDistinct("unit_std").alias("num_units"))
    assert num_units_by_id.filter(F.col("num_units") > 1).count() == 0

    # check modal units
    assert set([row["unit_std"] for row in has_unit.filter(F.col("concept_id_std") == 1).select("unit_std").collect()]) == {"mm"}
    assert set([row["unit_std"] for row in has_unit.filter(F.col("concept_id_std") == 5).select("unit_std").collect()]) == {"mg/mL"}
    assert set([row["unit_std"] for row in has_unit.filter(F.col("concept_id_std") == 4).select("unit_std").collect()]) == {"rusty_spoons"}

def test_harmonize_values_units_fauxmop_grouped(spark, yaml_filepath_fauxmop_grouped):

    # harmonize
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_grouped)
    yaml_data["groups"]["labs"]["foobar"]["unit"] = "cm"
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_grouped, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_grouped, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)
    msmt = std.harmonize_values_units(spark, msmt, yaml_data)

    # test
    has_unit = msmt.filter(F.col("unit_std").isNotNull())
    assert set([row["unit_std"] for row in has_unit.filter(F.col("concept_id_std") == 3).select("unit_std").collect()]) == {"cm"}

def test_normalize_text_values_fauxmop_basic(spark, yaml_filepath_fauxmop_basic):

    # harmonize
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    msmt = std.read_measurements(spark, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_fauxmop_basic, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)
    msmt = std.harmonize_values_units(spark, msmt, yaml_data)
    msmt = std.normalize_text_values(msmt)

    # test
    assert msmt.filter(F.col("value") == "EighT ").count() == 1
    std_value = [row["text_value_std"] for row in msmt.filter(F.col("value") == "EighT ").collect()][0]
    assert std_value == "eight"

def test_synthea(spark, yaml_filepath_synthea):

    # harmonize
    yaml_data = std.parse_yaml(yaml_filepath_synthea)
    msmt = std.read_measurements(spark, yaml_filepath_synthea, yaml_data)
    msmt = std.make_joins(spark, msmt, yaml_filepath_synthea, yaml_data)
    msmt = std.extract_values(msmt, yaml_data)
    msmt = std.apply_groupings(msmt, yaml_data)
    msmt = std.harmonize_values_units(spark, msmt, yaml_data)
    msmt = std.normalize_text_values(msmt)
    std.check_outputs(msmt)

    # basic tests
    assert "numeric_value_std" in msmt.columns
    assert "unit_std" in msmt.columns
    assert "concept_id_std" in msmt.columns

    # test unit present IFF numeric value is
    assert msmt.filter(F.col("numeric_value_std").isNotNull() & F.col("unit_std").isNull()).count() == 0
    assert msmt.filter(F.col("unit_std").isNotNull() & F.col("numeric_value_std").isNull()).count() == 0

    # test non-null unit is homogenous in concept_id_st
    has_unit = msmt.filter(F.col("unit_std").isNotNull())
    num_units_by_id = has_unit.groupBy("concept_id_std").agg(F.countDistinct("unit_std").alias("num_units"))
    assert num_units_by_id.filter(F.col("num_units") > 1).count() == 0