from argparse import ArgumentParser
import yaml
from pathlib import Path
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def get_spark_session():
    print("**************** Creating a new Spark Session ****************")
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("omop-standardizer")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    return spark

def parse_yaml(yaml_filepath):
    """
    Parse yaml file with wokflow details
    """
    print("**************** Parsing YAML ****************")
    with open(yaml_filepath, 'r') as file:
        loaded_data = yaml.safe_load(file)
    return loaded_data

def check_yaml(yaml_data):
    """
    Ensure yaml is correctly formatted
    """
    print("**************** Checking YAML ****************")
    if "paths" not in yaml_data:
        raise Exception("YAML file - missing Block: paths")
    for req in ["pathmode", "measurement", "id_to_unit"]:
        if req not in yaml_data["paths"]:
            raise Exception(f"YAML file - Block: paths, missing field {req}")
    if "id" not in yaml_data:
            raise Exception("YAML file - missing Block: id")
    if "joins" in yaml_data:
        for table, meta in yaml_data["joins"].items():
            for req in ["path", "keys", "msmt_on", "meta_on", "cardinality"]:
                if req not in meta:
                    raise Exception(f"YAML file - Block: joins, Table: {table}, missing required field {req}")
    if "values" not in yaml_data:
        raise Exception("YAML file - missing Block: values")
    for req in ["text_value", "numeric_value", "unit"]:
        if req not in yaml_data["values"]:
            raise Exception(f"YAML file - Block: values, missing field {req}")
    if "groups" in yaml_data:
        for domain, groups in yaml_data["groups"].items():
            for group, meta in groups.items():
                for req in ["id", "rule"]:
                    if req not in meta:
                        raise Exception(f"YAML file - Block: groups, Domain: {domain}, Group: {group}, missing required field {req}")

def _convert_rel_path(yaml_filepath, rel_path):
    """
    Convert relative path to absolute path, given the path to yaml it was read from (rel to runner!)
    """
    yaml_pa = Path(yaml_filepath).resolve().parent
    abs_path = (yaml_pa / rel_path).resolve()
    return str(abs_path)

def read_measurements(spark, yaml_filepath, yaml_data):
    """
    Read measurements table
    """
    print("**************** Reading Measurements ****************")
    mpath = yaml_data["paths"]["measurement"]
    pathmode = yaml_data["paths"]["pathmode"]
    if pathmode == "relative":
        mdata = spark.read.csv(_convert_rel_path(yaml_filepath, mpath), header=True, inferSchema=True, escape='"', multiLine=True)
    elif pathmode == "absolute":
        mdata = spark.read.csv(mpath, header=True, inferSchema=True, escape='"', multiLine=True)
    else:
        raise Exception(f"Invalid pathmode: {pathmode}")
    return mdata

def make_joins(spark, msmt, yaml_filepath, yaml_data):
    """
    Apply user-defined joins to measurements table
    """
    print("**************** Applying Joins ****************")
    pathmode = yaml_data["paths"]["pathmode"]
    if "joins" not in yaml_data:
        return msmt
    joins = yaml_data["joins"]
    for join in joins.values():
        table_path = join["path"]
        if pathmode == "relative":
            table = spark.read.csv(_convert_rel_path(yaml_filepath, table_path), header=True, inferSchema=True, escape='"', multiLine=True)
        elif pathmode == "absolute":
            table = spark.read.csv(table_path, header=True, inferSchema=True, escape='"', multiLine=True)
        else:
            raise Exception(f"Invalid pathmode: {pathmode}")    
        table = table.select(join["keys"])
        if join["cardinality"] == "many":
            table = table.groupBy(join["meta_on"]).agg(*[F.collect_list(c).alias(c) for c in table.columns if c != join["meta_on"]])
        msmt = msmt.join(
            table,
            F.col(join["msmt_on"]) == F.col(join["meta_on"]),
            "left"
        )
    return msmt

def extract_values(msmt, yaml_data):
    """
    Extract text/numeric values and units in measurements acc. user-defined rules
    """
    print("**************** Extracting Values ****************")
    nval_colexpr = yaml_data["values"]["numeric_value"]
    tval_colexpr = yaml_data["values"]["text_value"]
    unit_colexpr = yaml_data["values"]["unit"]
    msmt = msmt.withColumn("numeric_value", eval(nval_colexpr))
    msmt = msmt.withColumn("text_value", eval(tval_colexpr))
    msmt = msmt.withColumn("unit", eval(unit_colexpr))
    return msmt

def apply_groupings(msmt, yaml_data):
    """
    Apply user-defined groupings
    """
    print("**************** Applying Groupings ****************")
    if "groups" not in yaml_data:
        msmt = msmt.withColumn("concept_id_std", F.col(yaml_data["id"]))
    else:
        groupings = {metadata["id"]:metadata["rule"] for domain, block in yaml_data["groups"].items() for category, metadata in block.items()}
        msmt = msmt.withColumn("matches", F.array_compact(F.array(*[F.when(eval(rule), id) for id, rule in groupings.items()])))
        msmt = msmt.withColumn("matched_concept_id", F.explode_outer("matches")) # preserve rows with null
        msmt = msmt.withColumn("concept_id_std", F.coalesce(F.col("matched_concept_id"), F.col(yaml_data["id"])))
        msmt = msmt.drop("matches", "matched_concept_id")

    # now that groupings are determined, drop joined columns
    if "joins" in yaml_data:
        joins = yaml_data["joins"]
        for table, meta in joins.items():
            msmt = msmt.drop(*meta["keys"])
            
    return msmt

def _read_unit_ladder():
    with open(Path(__file__).parent / "ladder.yaml") as file:
        loaded_data = yaml.safe_load(file)
    return loaded_data

def harmonize_values_units(spark, msmt, yaml_data):
    """
    Harmonize values and ("homogenize") units within each group, defined by std_concept_id
    GUARANTEE:
    1. row has std_numeric_value iff it has std_unit
    2. non-null values of unit_std are homogenous within concept_id_std group (numeric_value_std matches)
    3. a unit is not dropped if it is the selected unit, even if it is not in the conversion ladder
    DOES NOT GUARANTEE:
    1. all conversions succeed: in case of unladdered (unknown), unselected units that must therefore be converted, set numeric_value_std, unit_std = null
    """
    print("**************** Harmonizing Numeric Values ****************")

    # extract rows with numeric values
    has_numeric = msmt.filter(F.col("numeric_value").isNotNull())

    # extract rows without numeric values and nullify units, values
    non_numeric = msmt.filter(F.col("numeric_value").isNull())
    non_numeric = non_numeric.withColumn("numeric_value_std", F.lit(None))
    non_numeric = non_numeric.withColumn("unit_std", F.lit(None))
    
    # determine target unit for each concept id assoc. w/ numeric values
    target_units = has_numeric.groupBy(F.col("concept_id_std")).agg(F.mode("unit").alias("tgt_unit"))

    # add/override with user-defined units
    if "groups" in yaml_data:
            id_to_unit = [
                (fields["id"], fields["unit"]) for domain, group_collection in yaml_data['groups'].items() for group, fields in group_collection.items() if "unit" in fields
            ]
            if id_to_unit:
                id_to_unit_df = spark.createDataFrame(id_to_unit, ["concept_id_std", "override_unit"])
                target_units = target_units.join(id_to_unit_df, "concept_id_std", "left")
                target_units = target_units.withColumn("tgt_unit", F.coalesce(F.col("override_unit"), F.col("tgt_unit"))).drop("override_unit")

    # infer target unit for each row
    has_numeric = has_numeric.join(target_units, "concept_id_std", "left")

    # read unit ladder and format for mappings
    unit_ladder = _read_unit_ladder()
    unit_to_ladder = {unit:ladder for ladder, conversions in unit_ladder.items() for unit, base in conversions.items()}
    unit_to_ladder_map = F.create_map([F.lit(x) for kv in unit_to_ladder.items() for x in kv])
    unit_to_base = {unit:base for ladder, conversions in unit_ladder.items() for unit, base in conversions.items()}
    unit_to_base_map = F.create_map([F.lit(x) for kv in unit_to_base.items() for x in kv])

    # infer source unit ladder and target unit ladder
    has_numeric = has_numeric.withColumn("src_ladder", unit_to_ladder_map[F.col("unit")])
    has_numeric = has_numeric.withColumn("tgt_ladder", unit_to_ladder_map[F.col("tgt_unit")])

    # infer source unit base and target unit base
    has_numeric = has_numeric.withColumn("src_base", unit_to_base_map[F.col("unit")])
    has_numeric = has_numeric.withColumn("tgt_base", unit_to_base_map[F.col("tgt_unit")])

    # infer conversion rate as tgt_base/src_base
    has_numeric = has_numeric.withColumn("conversion_rate", F.col("tgt_base") / F.col("src_base"))

    # perform conversion in cases where src and tgt ladders match
    has_numeric = has_numeric.withColumn(
        "numeric_value_std",
        F.when(F.col("unit") == F.col("tgt_unit"), F.col("numeric_value"))
        .when(F.col("src_ladder") == F.col("tgt_ladder"), F.col("numeric_value") * F.col("conversion_rate"))
        .otherwise(None)
    )

    # promote target unit to unit_std in cases where this succeeded
    has_numeric = has_numeric.withColumn(
        "unit_std",
        F.when(F.col("numeric_value_std").isNotNull(), F.col("tgt_unit")).otherwise(None)
    )

    # link numeric values and non-numeric values back together
    has_numeric = has_numeric.drop("tgt_unit", "src_ladder", "tgt_ladder", "src_base", "tgt_base", "conversion_rate")
    res = has_numeric.unionByName(non_numeric)

    return res

def normalize_text_values(msmt):
    """
    Standardize text values dataset-wide
    """
    print("**************** Normalizing Textual Values ****************")
    msmt = msmt.withColumn("text_value_std", F.lower(F.trim(F.regexp_replace(F.col("text_value"), r"\s+", " "))))
    return msmt

def check_outputs(msmt):

    # print message
    print("**************** Testing Outputs ****************")

    # column guards
    for col in ["concept_id_std", "numeric_value_std", "text_value_std"]:
        if col not in msmt.columns:
            raise Exception(f"Missing {col} col")
    
    # check unit is present iff numeric value is
    wrongA = msmt.filter(F.col("unit_std").isNotNull() & F.col("numeric_value_std").isNull()).count()
    wrongB = msmt.filter(F.col("unit_std").isNull() & F.col("numeric_value_std").isNotNull()).count()
    if wrongA + wrongB != 0:
        raise Exception("Detected columns with either unit_std and not numeric_value_std or vice-versa")
    
    # test non-null unit_std is homogenous in concept_id_std
    has_numeric = msmt.filter(F.col("numeric_value_std").isNotNull())
    num_units_by_cid = has_numeric.groupBy("concept_id_std").agg(F.countDistinct("unit_std").alias("num_units"))
    if num_units_by_cid.filter(F.col("num_units") > 1).count() != 0:
        raise Exception("Detected concept_id_std with more than one unit_std assigned")

def write_results(msmt, yaml_filepath, yaml_data):

    # message
    print("**************** Writing Results ****************")
    pathmode = yaml_data["paths"]["pathmode"]

    # build id to unit and paths
    has_unit = msmt.filter(F.col("unit_std").isNotNull())
    id_to_unit = has_unit.groupBy("concept_id_std").agg(F.first("unit_std").alias("unit_std"))
    if pathmode == "relative":
        id_to_unit_write_path = _convert_rel_path(yaml_filepath, yaml_data["paths"]["id_to_unit"])
        msmt_write_path = _convert_rel_path(yaml_filepath, yaml_data["paths"]["measurement"].replace(".csv", "") + "_std")
    elif pathmode == "absolute":
        id_to_unit_write_path = yaml_data["paths"]["id_to_unit"]
        msmt_write_path = yaml_data["paths"]["measurement"].replace(".csv", "") + "_std"
    else:
        raise Exception(f"Detected invalid pathmode: {pathmode}")

    # write msmt and id_to_unit
    msmt.write.mode("overwrite").format("csv").option("header", True).option("escape", '"').save(msmt_write_path)
    id_to_unit.write.mode("overwrite").format("csv").option("header", True).option("escape", '"').save(id_to_unit_write_path)

def standardize(spark, yaml_filepath, test=True):
    yaml_data = parse_yaml(yaml_filepath)
    check_yaml(yaml_data)
    msmt = read_measurements(spark, yaml_filepath, yaml_data)
    msmt = make_joins(spark, msmt, yaml_filepath, yaml_data)
    msmt = extract_values(msmt, yaml_data)
    msmt = apply_groupings(msmt, yaml_data)
    msmt = harmonize_values_units(spark, msmt, yaml_data)
    msmt = normalize_text_values(msmt)
    if test:
        check_outputs(msmt)
    write_results(msmt, yaml_filepath, yaml_data)

def main():
    parser = ArgumentParser(
        prog="conqrd",
        description="standardizes clinical measurements and observations with heterogenous formats"
    )
    parser.add_argument("--file", required=True)
    args = parser.parse_args()
    yaml_filepath = args.file
    spark = get_spark_session()
    standardize(spark, yaml_filepath)

if __name__ == "__main__":
    main()