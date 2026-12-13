.PHONY: test eval serve client bench clean

test:
	python3 -m unittest discover -s tests -v

eval:
	python3 evals/run_evals.py

serve:
	python3 -m kv_store.cli serve --wal kv_store.wal

client:
	python3 -m kv_store.cli client ping

bench:
	python3 -m kv_store.cli benchmark

clean:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -f *.wal
