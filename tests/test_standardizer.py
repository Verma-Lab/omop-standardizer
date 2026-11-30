import pytest
import concordia.standardizer as std

def test_parse_yaml_fauxmop_basic(yaml_filepath_fauxmop_basic):
    yaml_data = std.parse_yaml(yaml_filepath_fauxmop_basic)
    assert "paths" in yaml_data
    assert "id" in yaml_data
    assert "values" in yaml_data

def test_parse_yaml_synthea(yaml_filepath_synthea):
    yaml_data = std.parse_yaml(yaml_filepath_synthea)
    assert "paths" in yaml_data
    assert "id" in yaml_data
    assert "values" in yaml_data