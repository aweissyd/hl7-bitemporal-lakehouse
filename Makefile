PY ?= .venv/bin/python
HL7 ?= .venv/bin/hl7lake

.PHONY: install lint test test-all bench demo stream-up stream-demo serve clean

install:            ## create .venv with Spark, Kafka client and dev tools
	uv venv -p 3.12 .venv && uv pip install -p $(PY) -e ".[spark,stream,dev]"

lint:
	.venv/bin/ruff check src tests

test:               ## fast suite: parser, folds (property-based), bitemporal views, API
	$(PY) -m pytest -m "not spark"

test-all:           ## + Spark/Delta writer equivalence with the oracle (~3 min)
	$(PY) -m pytest

bench:              ## full benchmark -> reports/bench.json (~10 min)
	$(HL7) bench --patients 3000 --batches 24

demo:               ## small feed -> Delta lake -> API on :8000
	$(HL7) simulate --patients 300 --profile severe --out data/feed.jsonl
	$(HL7) ingest --input data/feed.jsonl --lake data/lake --batches 8
	HL7LAKE_LAKE=data/lake $(HL7) serve

stream-up:          ## Redpanda + topic
	docker compose up -d redpanda topic-init

stream-demo: stream-up   ## produce a severe-fault feed and stream it into Delta
	$(HL7) simulate --patients 1000 --profile severe --out data/stream-feed.jsonl
	$(HL7) produce --input data/stream-feed.jsonl --rate 400 & \
	$(HL7) stream --lake data/stream-lake --checkpoint data/checkpoints/stream --stop-after 30

serve:
	HL7LAKE_LAKE=data/lake $(HL7) serve

clean:
	rm -rf data .pytest_cache .ruff_cache
