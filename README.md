# github-events-spark

PySpark bronze/silver/gold pipeline over [GH Archive](https://www.gharchive.org/) hourly GitHub event
dumps, with measured before/after experiments for skewed joins, broadcast joins, small files and
partition pruning. Work in progress: results land here after the first benchmark run.
