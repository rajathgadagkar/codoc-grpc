.PHONY: proto test demo bench clean

proto:
	bash scripts/generate_proto.sh

test: proto
	pytest -v tests/

demo: proto
	python3 scripts/demo_multi_client.py

bench: proto
	python3 benchmarks/benchmark_codoc.py
	python3 benchmarks/plot_results.py

clean:
	rm -f document_pb2.py document_pb2_grpc.py
	rm -rf __pycache__ .pytest_cache
