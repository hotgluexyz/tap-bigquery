#!/usr/bin/env python
from setuptools import setup

setup(
    name="tap-bigquery",
    version="0.1.0",
    description="Singer.io tap for extracting data from BigQuery tables",
    author="FIXD Automotive, Inc",
    url="https://github.com/fixdauto/tap-bigquery",
    classifiers=["Programming Language :: Python :: 3 :: Only"],
    py_modules=["tap_bigquery"],
    install_requires=[
        "singer-python==5.12.1; python_version < '3.14'",
        # 5.12.1 pins pytz==2018.4, which conflicts with pandas 2.x
        "singer-python>=5.19,<6; python_version >= '3.14'",
        "requests==2.25.1",
        "google-cloud-bigquery==2.34.4; python_version < '3.14'",
        # 2.x imports pkg_resources, which current setuptools no longer ships;
        # the pandas extra brings db-dtypes, which 3.x needs for to_dataframe()
        "google-cloud-bigquery[pandas]>=3.30,<4; python_version >= '3.14'",
        "numpy==1.23.5; python_version < '3.14'",
        "numpy>=2.3.3; python_version >= '3.14'",
        "pandas==1.3.5; python_version < '3.14'",
        # pandas 3 removed DataFrame.applymap, which the tap uses
        "pandas>=2.3.3,<3; python_version >= '3.14'",
        "psutil==7.0.0",
        "pyarrow==17.0.0; python_version < '3.14'",
        "pyarrow>=22.0.0; python_version >= '3.14'",
    ],
    entry_points="""
    [console_scripts]
    tap-bigquery=tap_bigquery:main
    """,
    packages=["tap_bigquery"],
    include_package_data=True,
)
