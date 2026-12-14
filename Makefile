.PHONY: install lint test test-spark sample-run

install:
	pip install -e ".[dev]"

lint:
	ruff check .
	ruff format --check .

# Pure-Python tests; no JVM needed.
test:
	pytest -m "not spark"

# Needs Java 17+. Starts a local[2] Spark session.
test-spark:
	pytest -m spark -v

# The whole pipeline and every experiment on the committed 2,000-event sample.
sample-run:
	gh-events pipeline --raw sample/gharchive --lake build/lake --report build/sample-pipeline.json --driver-memory 2g
	gh-events experiments --lake build/lake --report build/sample-experiments.json \
		--partitions 8 --top-repos 50 --target-file-mb 1 --repeats 1 --driver-memory 2g
	gh-events render --pipeline build/sample-pipeline.json --experiments build/sample-experiments.json
