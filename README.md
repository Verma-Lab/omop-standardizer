<p align="center">
  <img src="https://raw.githubusercontent.com/Verma-Lab/omop-standardizer/main/images/concordia.png" height="96" alt="conqrd logo">
  <img src="https://raw.githubusercontent.com/Verma-Lab/omop-standardizer/main/images/grape_pixels.png" height="96" alt="conqrd logo">
  <img src="https://raw.githubusercontent.com/Verma-Lab/omop-standardizer/main/images/uves.png" height="96" alt="conqrd logo">
</p>

<h1 align="center">conqrd</h1>

<p align="center">
  <b>Config-driven standardization of clinical measurements and observations, built on PySpark.</b>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.12%2B-3776AB?logo=python&logoColor=white" alt="Python 3.12+">
  <img src="https://img.shields.io/badge/pyspark-4.0%2B-E25A1C?logo=apachespark&logoColor=white" alt="PySpark 4.0+">
  <img src="https://img.shields.io/badge/pyyaml-6.0%2B-CB171E" alt="PyYAML 6.0+">
  <img src="https://img.shields.io/badge/java-17%2B-007396?logo=openjdk&logoColor=white" alt="Java 17+">
  <img src="https://img.shields.io/pypi/v/conqrd" alt="PyPI version">
  <img src="https://img.shields.io/pypi/l/conqrd" alt="License">
</p>

---

Clinical measurement tables (OMOP `measurement`, Synthea `observations`, local EHR extracts) record the same quantity in many ways: different concept codes for the same lab, values in different units, numbers stored as text, and free text with inconsistent spacing and case. `conqrd` takes one YAML file describing your table and produces a standardized copy where:

- related concepts are grouped under one **standard concept id**,
- every numeric value in a group is converted to **one unit**,
- text values are **normalized**, and
- a lookup of each standard concept's unit is written alongside.

You describe *what* to standardize in YAML; `conqrd` handles the Spark pipeline.

## Contents

- [Installation](#installation)
- [Configuration](#configuration)
- [Usage](#usage)
- [Example](#example)
- [How it works](#how-it-works)
- [Output](#output)
- [Supported units](#supported-units)
- [Limitations](#limitations)
- [Development](#development)

---

## Installation

```bash
pip install conqrd
```

PySpark needs **Java 17 or newer**, which pip can't install. Check yours with `java -version`.

---

## Configuration

Everything `conqrd` does is defined in a single YAML file.

### Full schema

```yaml
paths:                          # required
  pathmode: relative|absolute   # how to interpret every path in this file (required)
  measurement: <path>           # input CSV (required)
  id_to_unit: <path>            # where to write the id-to-unit lookup (required)

id: <column name>               # fallback concept id column for ungrouped rows (required)

values:                         # required; all three fields required
  numeric_value: <expression>   # numeric value of the row (null if none)
  text_value: <expression>      # text value of the row (null if none)
  unit: <expression>            # unit of the numeric value

joins:                          # optional
  <table name>:
    path: <path>                # metadata CSV
    keys: [<col>, ...]          # columns to keep from it; include the join column
    msmt_on: <col>              # join column in the measurement table
    meta_on: <col>              # join column in the metadata table
    cardinality: one|many       # "many" collects the other key columns into arrays

groups:                         # optional
  <domain>:                     # any label, e.g. labs, vitals
    <group name>:               # any label, e.g. albumin
      id: <integer>             # standard concept id for this group (required)
      rule: <expression>        # boolean expression for membership (required)
      unit: <unit>              # target unit (optional; default: most common unit)
```

### `paths`

`pathmode` applies to **every** path in the file: `measurement`, `id_to_unit`, and each join's `path`.

| `pathmode` | Paths are... |
|---|---|
| `relative` | resolved relative to the **YAML file's folder**, not the folder you run `conqrd` from |
| `absolute` | passed to Spark exactly as written |

The standardized table is written next to the input as `<measurement>_std.csv`. For example, `data/labs.csv` produces `data/labs_std.csv`.

### `id`

The name of the column holding each row's original concept id. Rows that don't match any group keep this value as their standard concept id.

### `values`

Three [expressions](#expressions) that pull a numeric value, a text value and a unit out of each row. A row may have a numeric value, a text value, or neither.

```yaml
values:
  numeric_value: 'F.col("value").try_cast("double")'
  text_value: 'F.when(F.col("value").try_cast("double").isNull(), F.col("value"))'
  unit: 'F.col("unit")'
```

### `joins`

Metadata tables to attach before grouping, so group rules can use their columns. Joined columns are dropped after grouping and don't appear in the output.

- **`cardinality: one`**: the metadata table has at most one row per join value, as with OMOP `concept`. Its columns are added as-is.
- **`cardinality: many`**: the metadata table has several rows per join value, as with OMOP `concept_ancestor`. They're collected into arrays first, so each measurement row stays one row. Use array functions in rules.

```yaml
joins:
  concept_ancestor:
    path: "vocab/concept_ancestor.csv"
    keys: ["descendant_concept_id", "ancestor_concept_id"]
    msmt_on: "measurement_concept_id"
    meta_on: "descendant_concept_id"
    cardinality: many
```

### `groups`

Buckets that collect related concepts under one standard concept id. Groups are nested under a domain label, which is for your organization only.

```yaml
groups:
  vitals:
    height:
      id: 40655804
      rule: 'F.array_contains("ancestor_concept_id", 40655804)'
      unit: cm
  labs:
    bmi:
      id: 44783982
      rule: 'F.col("measurement_concept_id").isin(44783982, 4245997)'
```

- A row whose `rule` is true gets that group's `id` as its `concept_id_std`.
- A row that matches **no** group keeps its value from the [`id`](#id) column.
- A row that matches **several** groups is **duplicated**, once per matching group.
- `unit` sets the group's target unit. Without it, the most common unit in the group is used.

### Expressions

`values` and group `rule`s take a **PySpark column expression written as a Python string**. `F` refers to `pyspark.sql.functions`. Wrap expressions in single quotes in YAML so you can use double quotes inside:

```yaml
numeric_value: 'F.coalesce(F.col("value_as_number"), F.col("value_source_value").try_cast("double"))'
rule: '(F.array_contains("ancestor_concept_id", 40652733)) | (F.col("measurement_concept_id") == 3020460)'
```

A `rule` must evaluate to a boolean column.

> **⚠️ Security:** expressions are run with Python's `eval()`. Only run config files you wrote or trust. A malicious config can execute arbitrary code.

### Example configs

The [`examples/`](https://github.com/Verma-Lab/omop-standardizer/tree/main/examples) folder has complete configs:

| File | Shows |
|---|---|
| `fauxmop-basic.yaml` | Minimal config: paths, id, values |
| `fauxmop-grouped.yaml` | A `many` join and a group rule |
| `synthea.yaml` | Synthea `observations.csv` |
| `pmbb.yaml` | Full OMOP vitals and labs setup with `absolute` paths |

---

## Usage

### Command line

```bash
conqrd --file config.yaml
```

The command starts its own local Spark session.

### Python

To use your own Spark session, such as on a cluster or in a notebook, call `standardize` directly:

```python
from conqrd import standardize

standardize(spark, "config.yaml")
```

It runs the full pipeline and writes the outputs to the paths in the config.

---

## Example

Given this input (`concept_id,value,unit`):

| concept_id | value | unit |
|---|---|---|
| 1 | 1000 | mm |
| 1 | 200 | cm |
| 1 | 2000 | mm |
| 1 | 1.1 | m |

`conqrd` picks the most common unit for concept `1` (`mm`) and converts every row to it:

| concept_id_std | value | unit | numeric_value_std | unit_std |
|---|---|---|---|---|
| 1 | 1000 | mm | 1000.0 | mm |
| 1 | 200 | cm | 2000.0 | mm |
| 1 | 2000 | mm | 2000.0 | mm |
| 1 | 1.1 | m | 1100.0 | mm |

---

## How it works

`conqrd` runs these steps in order:

1. **Read** the measurement CSV (header row required, column types inferred).
2. **Join** any metadata tables you list.
3. **Extract** `numeric_value`, `text_value` and `unit` using your expressions.
4. **Group** rows into standard concepts (`concept_id_std`) using your rules.
5. **Harmonize** numeric values and units within each group.
6. **Normalize** text values.
7. **Validate** the output (see [Guarantees](#guarantees)).
8. **Write** the standardized table and the id-to-unit lookup.

### Unit harmonization

For each `concept_id_std`:

1. **Pick a target unit**: the group's `unit` if set, otherwise the most common unit among that group's numeric rows.
2. **Convert** each numeric value to the target unit:
    - Already in the target unit: kept as is.
    - Unit and target unit belong to the same [unit ladder](#supported-units): converted by the ladder's ratio.
    - Otherwise: the conversion can't be done, so `numeric_value_std` and `unit_std` are null for that row. The row is kept, along with its original `numeric_value` and `unit`.
3. Rows without a numeric value always get null `numeric_value_std` and `unit_std`.

### Text normalization

`text_value_std` is `text_value` lowercased and trimmed, with runs of whitespace collapsed to a single space.

---

## Output

Spark writes each output as a **folder** containing a single `part-*.csv` file, not as a single CSV file. Outputs are overwritten on each run.

### Standardized table: `<measurement>_std.csv/`

All input columns are kept, plus:

| Column | Description |
|---|---|
| `numeric_value` | Extracted numeric value |
| `text_value` | Extracted text value |
| `unit` | Extracted unit |
| `concept_id_std` | Standard concept id (group `id`, or fallback `id` column) |
| `numeric_value_std` | Value converted to the group's unit, or null |
| `unit_std` | The group's unit, or null |
| `text_value_std` | Normalized text value |

### Unit lookup: `id_to_unit`

One row per `concept_id_std` that has a standardized unit, with columns `concept_id_std,unit_std`.

### Guarantees

Before writing, `conqrd` checks the following and raises an error if either fails:

- A row has `unit_std` **if and only if** it has `numeric_value_std`.
- Within each `concept_id_std`, every non-null `unit_std` is the **same**.

It does **not** guarantee that every numeric value converts. Values in units outside the target's ladder become null, as described in [Unit harmonization](#unit-harmonization).

---

## Supported units

Units convert only within the same ladder. Unit names must match **exactly**, including case.

| Ladder | Units |
|---|---|
| Mass concentration | `g/L` `g/dL` `g/mL` `mg/L` `mg/dL` `mg/mL` `ug/L` `ug/dL` `ug/mL` `mcg/L` `mcg/dL` `mcg/mL` `ng/L` `ng/dL` `ng/mL` `pg/mL` |
| Molar concentration | `mol/L` `mmol/L` `umol/L` `nmol/L` `pmol/L` |
| International units | `IU/L` `U/L` `Unit/L` `mIU/L` `mIU/mL` `uIU/mL` `IU/mL` `International Units/mL` |
| Cell count | `Cells/uL` `cells/mm3` `Cells/mL` `Cells/L` `Thousand/uL` `10^3/uL` `10^9/L` `Million/uL` `10^6/uL` `10^12/L` |
| Length | `m` `cm` `mm` `Inches` `Feet` |
| Mass | `kg` `g` `mg` `pg` `lb` `oz` |
| Volume | `L` `dL` `mL` `uL` `fL` |
| Pressure | `mmHg` `kPa` `cmH2O` |
| Time | `Second(s)` `ms` `min` `h` |
| Fraction | `fraction` `%` `mcg/mg` `mg/g` |
| Single-unit | `Leu/uL` `Counts/Min` `mm/h` `kg/m^2` `mL/min/1.73m2` `/hpf` |

A unit not listed here is still kept when it's the group's target unit. It just can't be converted to or from.

---

## Limitations

- Input and metadata files must be **CSV** with a header row.
- The `conqrd` command runs Spark in **local mode** with 2 cores and 4 GB of driver memory. To use other resources, call [`standardize`](#python) with your own session.

---

## Development

```bash
git clone https://github.com/Verma-Lab/omop-standardizer.git
cd omop-standardizer
python3.12 -m venv env
source env/bin/activate
pip install -e .
pip install pytest
pytest -v
```

`pip install -e .` installs the package in editable mode, so edits to `src/conqrd/` take effect without reinstalling.
