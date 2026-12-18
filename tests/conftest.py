"""Shared pytest configuration.

tests/spark needs PySpark, which only exists in the Spark image (no Java, no second
Spark on the host). On the host the folder is simply not collected; in the container
it is run with: .\\pf.ps1 spark-test
"""

import importlib.util

collect_ignore = [] if importlib.util.find_spec("pyspark") else ["spark"]
