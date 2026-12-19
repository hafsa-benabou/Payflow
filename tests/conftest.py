"""Shared pytest configuration.

Two test folders need a container, and the same mechanism skips them on the host:
    tests/spark     needs PySpark (Spark image only: no Java, no second Spark on
                    the host)                       -> .\\pf.ps1 spark-test
    tests/quality   needs great_expectations (quality image only: GX is not
                    installed on the host)          -> .\\pf.ps1 quality-test
A folder whose package is missing is simply not collected.
"""

import importlib.util

collect_ignore = [folder for folder, package in (("spark", "pyspark"), ("quality", "great_expectations"))
                  if importlib.util.find_spec(package) is None]
