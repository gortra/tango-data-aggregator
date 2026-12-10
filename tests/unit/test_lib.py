import tangods_data_aggregator as tda


def test_package_imports():
    assert tda.__version__
    assert tda.DataAggregator.__name__ == "DataAggregator"
    assert tda.RunConfigurator.__name__ == "RunConfigurator"
