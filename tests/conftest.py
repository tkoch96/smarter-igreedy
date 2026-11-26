def pytest_configure(config):
    config.addinivalue_line(
        "markers", "slow: heavy real-data tests (world pickle + fiber model)")
