import subprocess
import sys

import tangods_data_aggregator as tda


def test_package_imports():
    assert tda.__version__
    assert tda.DataAggregator.__name__ == "DataAggregator"
    assert tda.RunConfigurator.__name__ == "RunConfigurator"


def test_package_imports_without_pytango():
    code = (
        "import sys; sys.modules['tango'] = None\n"
        "import tangods_data_aggregator, tangods_data_aggregator.store\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
