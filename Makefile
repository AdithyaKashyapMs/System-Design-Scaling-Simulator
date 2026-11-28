.PHONY: up down logs seed smoke bench test lint loadtest dev simulator models real sim

up:            ## build and start the whole platform
	docker compose up -d --build --wait

down:          ## stop and remove containers + volumes
	docker compose down -v

logs:
	docker compose logs -f gateway worker

seed:          ## load the system-design knowledge base for RAG
	python3 scripts/seed_docs.py

smoke:         ## end-to-end checks against the running stack
	python3 scripts/smoke_test.py

bench:         ## run all experiments, writes bench/results/results.md
	.venv/bin/python bench/run_benchmarks.py

dev:           ## local venv for tests/lint/benchmarks
	python3 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt

test:
	.venv/bin/pytest -q

lint:
	.venv/bin/ruff check .

loadtest:
	locust -f loadtest/locustfile.py --host http://localhost:8088

simulator:     ## the original single-file, in-process simulator
	python3 simulator/system_design_simulator.py

models:        ## download the real models and let Ollama decode 4 requests in parallel (macOS)
	ollama pull qwen2.5:0.5b && ollama pull qwen2.5:1.5b && ollama pull nomic-embed-text
	launchctl setenv OLLAMA_NUM_PARALLEL 4 && brew services restart ollama

real:          ## switch this machine to real models and restart
	cp -n .env.example .env || true
	docker compose up -d --build --wait

sim:           ## switch back to the simulator (keeps your .env as .env.real)
	mv .env .env.real
	docker compose up -d --build --wait
